import polars as pl
import snowflake.connector

conn_params = {
    "user": "MOHAMED.ELMAKI@DUBAIAIRPORTS.AE",
    "authenticator": "externalbrowser",
    "account": "DUBAIAIRPORTS-DLHPROD",
    "warehouse": "VW_DTP_CORE",
    "database": "DTP_STAGING",
    "schema": "xovis_dwtrans",
    "role": "ROLE_BT_DATA_CHAMPION"
}

sql_query = """
SELECT
  ITEM, INAM, QURN, URNO, PLCE, CDAT, USEC,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'ForwExits' THEN VALU END) AS ForwExits,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'DayPaxTotal' THEN VALU END) AS DayPaxTotal,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'IsOpen'   THEN VALU END) AS IsOpen,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'DayOpenTime'   THEN VALU END) AS DayOpenTm,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'Capacity'   THEN VALU END) AS Capacity,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'QueueName'   THEN VALU END) AS QueueName,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'Throughput'   THEN VALU END) AS Throughput_c,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'OpenLines'   THEN VALU END) AS OpenLines,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'QueueLength'   THEN VALU END) AS QueueLength,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'WaitB'   THEN VALU END) AS WaitB,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'WaitF'   THEN VALU END) AS WaitF,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'NA'   THEN VALU END) AS NA,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'TotalPax'   THEN VALU END) AS TotalPax,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'WaitDisplay'   THEN VALU END) AS WaitDisplay,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'Overflow'   THEN VALU END) AS Overflow,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'ProcessTime'   THEN VALU END) AS ProcessTime,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'Entries'   THEN VALU END) AS Entries,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'PaxPsqm'   THEN VALU END) AS PaxPsqm,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'Kpi2'   THEN VALU END) AS Kpi2,
  MAX(CASE WHEN coalesce(pnam, 'NA') = 'Kpi1'   THEN VALU END) AS Kpi1
FROM dtp_staging.xovis_dwtrans.qintab
GROUP BY ITEM, INAM, QURN, URNO, PLCE, CDAT, USEC
"""

conn = snowflake.connector.connect(**conn_params)
cur = conn.cursor()
cur.execute(sql_query)

cols = [col[0] for col in cur.description]  
rows = cur.fetchall()
df = pl.DataFrame(rows, schema=cols)

cur.close()
conn.close()

print(df.head(20))