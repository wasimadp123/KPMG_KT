CREATE OR REPLACE PROCEDURE DTP_DATAMART.FLIGHT.CHECK_DATA_INGESTION_ERROR()
RETURNS VARCHAR
LANGUAGE JAVASCRIPT
EXECUTE AS CALLER
AS '
  // 1) list of tables and their duplication-check SQL
  const checks = [
    {
      tableName: ''afttab'',
      sqlText: `
        SELECT urno, COUNT(*) AS records_count
        FROM dubaiairports_dlhprod_dtp_staging_share.odmp_dxb_cdc_dbo.afttab
        WHERE rdel IS NULL AND _fivetran_deleted = ''FALSE''
        GROUP BY urno
        HAVING COUNT(*) > 1
      `
    },
    {
      tableName: ''h00tab'',
      sqlText: `
        SELECT urno, fieldname, updatedon, usec, messagetype, newvalue, oldvalue, COUNT(*) AS records_count
        FROM dubaiairports_dlhprod_dtp_staging_share.odmp_h00tab_dxb_api.h_00_tab
        where urno <> ''0''
        GROUP BY urno, fieldname, updatedon, usec, messagetype, newvalue, oldvalue
        HAVING COUNT(*) > 1
      `
    }
  ];

  let offending = [];

  // 2) iterate checks
  for (let chk of checks) {
    let rs = snowflake
      .createStatement({ sqlText: chk.sqlText })
      .execute();

    // count how many duplicate rows were returned
    let dupCount = 0;
    while (rs.next()) { dupCount++; }

    if (dupCount > 0) {
      // 3) insert a log row
      const cleanSql = chk.sqlText.replace(/''/g, "''''");
      const insertLog = `
        INSERT INTO dtp_staging.logs.data_ingestion_errors
          (log_id, table_name, error_type, records_count, sql_query, failure_time)
        VALUES
          (
            CONCAT(''(${chk.tableName})'', cast(CURRENT_TIMESTAMP() as varchar)),
            ''${chk.tableName}'',
            ''duplication'',
            ${dupCount},
            ''${cleanSql}'',
            CURRENT_TIMESTAMP()
          )
      `;
      snowflake.createStatement({ sqlText: insertLog }).execute();
      offending.push(chk.tableName);
    }
  }

  // 4) if any duplicates found, throw
  if (offending.length > 0) {
    throw new Error(
      ''Duplication error in table(s): '' + offending.join('', '')
    );
  }

  return ''No duplicates found'';
';