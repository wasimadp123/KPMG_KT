-----TO TEST IF ALL RECORDS HAVE 1440 RECORDS PER DAY-----
 
WITH bounds AS (
    SELECT 
        area_name_xovis,
        queue_name,
        CAST(MIN(date_time) AS DATE) AS min_date,
        CAST(MAX(date_time) AS DATE) AS max_date
    FROM DTP_DATAMART.XOVIS.XOVIS_QUEUE_F
    GROUP BY 1,2
)
SELECT  
    CAST(a.date_time AS DATE) AS dt,
    a.area_name_xovis,
    a.queue_name,
    COUNT(*) AS record_count
FROM DTP_DATAMART.XOVIS.XOVIS_QUEUE_F a
JOIN bounds b 
    ON a.area_name_xovis = b.area_name_xovis
   AND a.queue_name = b.queue_name
   AND CAST(a.date_time AS DATE) > b.min_date+1
   AND CAST(a.date_time AS DATE) < b.max_date-1
GROUP BY 1,2,3
HAVING COUNT(*) != 1440
ORDER BY 1,2,3;