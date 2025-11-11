import os, time, uuid, io, json
from typing import Optional, List
from fastapi import FastAPI, Request, HTTPException
from pydantic import BaseModel
import boto3, pandas as pd, pyarrow as pa, pyarrow.parquet as pq

REGION = os.environ["AWS_REGION"]
BUCKET = os.environ["BUCKET_NAME"]
DDB_TABLE = os.environ["DDB_TABLE"]
ATHENA_DB = os.environ["ATHENA_DB"]
ATHENA_WG = os.environ.get("ATHENA_WORKGROUP","primary")
ATHENA_OUT = os.environ["ATHENA_OUTPUT_S3"]
SNS_TOPIC = os.environ["SNS_TEXTRACT_TOPIC_ARN"]
SNS_ROLE  = os.environ["SNS_TEXTRACT_ROLE_ARN"]

s3 = boto3.client("s3", region_name=REGION)
ddb = boto3.resource("dynamodb", region_name=REGION).Table(DDB_TABLE)
textract = boto3.client("textract", region_name=REGION)
sns = boto3.client("sns", region_name=REGION)
athena = boto3.client("athena", region_name=REGION)

app = FastAPI(title="Invoices MVP (simple)")

class PresignIn(BaseModel):
    filename: str
    mime: str = "application/pdf"

class IngestIn(BaseModel):
    s3_key: str
    invoice_id: Optional[str] = None

def nowiso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

def run_athena(sql: str):
    q = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": ATHENA_DB},
        WorkGroup=ATHENA_WG,
        ResultConfiguration={"OutputLocation": ATHENA_OUT},
    )
    qid = q["QueryExecutionId"]
    while True:
        st = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]["State"]
        if st in ("SUCCEEDED","FAILED","CANCELLED"): break
        time.sleep(0.7)
    if st != "SUCCEEDED": return []
    res = athena.get_query_results(QueryExecutionId=qid)
    cols = [c["Label"] for c in res["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]]
    rows = []
    for r in res["ResultSet"]["Rows"][1:]:
        rows.append({c: d.get("VarCharValue") for c, d in zip(cols, r["Data"])})
    return rows

def write_parquet_to_s3(df: pd.DataFrame, prefix: str, dt: str):
    y, m = dt[:4], dt[5:7]
    table = pa.Table.from_pandas(df)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    key = f"{prefix}/year={y}/month={m}/part-{uuid.uuid4()}.parquet"
    s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue())
    return key

def extract_from_textract_pages(pages: List[dict], job_id: str):
    docs = []
    for p in pages: docs += p.get("ExpenseDocuments", [])
    if not docs: return None, []

    sf = docs[0].get("SummaryFields", [])
    def sval(t):
        for f in sf:
            if (f.get("Type") or {}).get("Text") == t:
                vd = f.get("ValueDetection") or {}
                return vd.get("Text")
        return None

    inv = {
        "invoice_id": job_id,
        "provider_id": sval("VENDOR_TAX_ID") or (sval("VENDOR_NAME") or "UNKNOWN"),
        "provider_name": sval("VENDOR_NAME") or "UNKNOWN",
        "invoice_date": (sval("INVOICE_RECEIPT_DATE") or time.strftime("%Y-%m-%d")),
        "currency": sval("CURRENCY") or "PEN",
        "subtotal": float((sval("SUBTOTAL") or "0").replace(",", ".")),
        "tax_total": float((sval("TOTAL_TAX") or "0").replace(",", ".")),
        "grand_total": float((sval("TOTAL") or "0").replace(",", ".")),
        "job_id": job_id
    }

    items=[]
    lig = docs[0].get("LineItemGroups", [])
    if lig:
        ln=1
        for it in lig[0].get("LineItems", []):
            desc=qty=price=total=None
            for c in it.get("LineItemExpenseFields", []):
                t = (c.get("Type") or {}).get("Text")
                v = (c.get("ValueDetection") or {}).get("Text")
                if t=="ITEM": desc=v
                if t=="QUANTITY": qty=v
                if t=="PRICE": price=v
                if t=="TOTAL": total=v
            def dec(x, nd=4):
                try: return round(float(str(x).replace(",",".")), nd)
                except: return None
            items.append({
                "invoice_id": job_id,
                "line_no": ln,
                "description": desc,
                "quantity": dec(qty),
                "unit_price": dec(price),
                "line_total": dec(total, 2),
                "tax_rate": None
            })
            ln+=1
    return inv, items

def pages_from_job(job_id: str):
    pages=[]; token=None
    while True:
        args={"JobId": job_id, "MaxResults":1000}
        if token: args["NextToken"]=token
        out = textract.get_expense_analysis(**args)
        pages.append(out)
        token = out.get("NextToken")
        if not token: break
    return pages

@app.post("/api/presign")
def presign(inp: PresignIn):
    key = f"raw/{int(time.time())}-{uuid.uuid4()}.pdf"
    url = s3.generate_presigned_url(
        "put_object",
        Params={"Bucket": BUCKET, "Key": key, "ContentType": inp.mime},
        ExpiresIn=900, HttpMethod="PUT"
    )
    return {"url": url, "key": key}

@app.post("/api/ingest")
def ingest(inp: IngestIn):
    inv_id = inp.invoice_id or str(uuid.uuid4())
    ddb.put_item(Item={
        "invoice_id": inv_id,
        "status": "PROCESSING",
        "s3_raw_key": inp.s3_key,
        "created_at": nowiso(),
        "updated_at": nowiso()
    })
    resp = textract.start_expense_analysis(
        DocumentLocation={"S3Object": {"Bucket": BUCKET, "Name": inp.s3_key}},
        NotificationChannel={"SNSTopicArn": SNS_TOPIC, "RoleArn": SNS_ROLE}
    )
    ddb.update_item(
        Key={"invoice_id": inv_id},
        UpdateExpression="SET job_id=:j",
        ExpressionAttributeValues={":j": resp["JobId"]}
    )
    return {"invoice_id": inv_id, "job_id": resp["JobId"]}

@app.post("/api/textract/callback")
async def textract_callback(request: Request):
    body = await request.body()
    try:
        msg = json.loads(body.decode("utf-8"))
    except:
        raise HTTPException(400, "invalid SNS")

    typ = request.headers.get("x-amz-sns-message-type")
    if typ == "SubscriptionConfirmation":
        sns.confirm_subscription(TopicArn=msg["TopicArn"], Token=msg["Token"])
        return {"ok": True, "subscribed": True}

    if typ == "Notification":
        notif = json.loads(msg["Message"])
        if notif.get("Status") != "SUCCEEDED":
            return {"ok": True, "ignored": notif.get("Status")}
        job_id = notif["JobId"]
        pages = pages_from_job(job_id)
        json_key = f"processed/{job_id}.json"
        s3.put_object(Bucket=BUCKET, Key=json_key, Body=json.dumps(pages).encode("utf-8"))

        inv, items = extract_from_textract_pages(pages, job_id)
        if inv:
            ddb.update_item(
                Key={"invoice_id": job_id},
                UpdateExpression=("SET #s=:s, s3_json_key=:k, provider_name=:pn, "
                                  "invoice_date=:d, currency=:cur, subtotal=:sub, "
                                  "tax_total=:tax, grand_total=:gt, updated_at=:u"),
                ExpressionAttributeNames={"#s":"status"},
                ExpressionAttributeValues={
                    ":s":"PROCESSED", ":k":json_key, ":pn":inv["provider_name"],
                    ":d":inv["invoice_date"], ":cur":inv["currency"], ":sub":inv["subtotal"],
                    ":tax":inv["tax_total"], ":gt":inv["grand_total"], ":u":nowiso()
                }
            )
            dfinv = pd.DataFrame([{
                **inv,
                "year": int(inv["invoice_date"][:4]),
                "month": int(inv["invoice_date"][5:7])
            }])
            write_parquet_to_s3(dfinv, "curated/fact_invoices", inv["invoice_date"])
            if items:
                dfit = pd.DataFrame(items)
                dfit["year"] = int(inv["invoice_date"][:4]); dfit["month"] = int(inv["invoice_date"][5:7])
                write_parquet_to_s3(dfit, "curated/fact_items", inv["invoice_date"])
        return {"ok": True}

    return {"ok": True}

@app.get("/api/invoices/{invoice_id}")
def get_invoice(invoice_id: str):
    r = ddb.get_item(Key={"invoice_id": invoice_id})
    if "Item" not in r: raise HTTPException(404, "not found")
    return r["Item"]

@app.get("/api/analytics/spend-by-month")
def spend_by_month(frm: str, to: str):
    sql = f"""
    SELECT year, month, CAST(SUM(grand_total) AS DECIMAL(18,2)) AS total_spend
    FROM fact_invoices
    WHERE (year*100+month) BETWEEN ({frm.replace('-','')}) AND ({to.replace('-','')})
    GROUP BY year, month
    ORDER BY year, month;
    """
    return run_athena(sql)

@app.get("/api/healthz")
def healthz(): return {"ok": True}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
