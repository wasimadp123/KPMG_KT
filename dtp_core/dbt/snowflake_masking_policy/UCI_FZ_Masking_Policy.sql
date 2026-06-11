
-------------------------------  Simulate the FZDCS data in DEV DTP_STAGING --------------------------------------  
Create schema DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME;
create or replace table DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS as(  
select * from  DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.FZDCS_DAILY_EMAIL_DATETIME.FZDCS limit 100) ;


------------------------------- Update the  masking policy if it exists -------------------------------------------- 

SHOW MASKING POLICIES LIKE 'FZDCSMASKINGPOLICY';

--Unset the Sensitive Tag first
ALTER TABLE DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS MODIFY COLUMN CHECKIN_AGENT_USERNAME UNSET TAG SENSITIVE_TAG;
ALTER TABLE DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCSMASKINGPOLICY UNSET TAG SENSITIVE_TAG;
ALTER TABLE DTP_DATAMART.PUBLIC UNSET TAG SENSITIVE_TAG;

ALTER TAG DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.SENSITIVE_TAG UNSET MASKING POLICY DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCSMASKINGPOLICY;

DROP TAG DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.SENSITIVE_TAG;

--Unset the MASKING POLICY
ALTER TABLE DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS MODIFY COLUMN CHECKIN_AGENT_USERNAME UNSET MASKING POLICY;

DROP MASKING POLICY DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCSMASKINGPOLICY;

------------------------------ Create A SENSITIVE_TAG and Attach it to masking policy --------------------------------

-----1. Create A Sensitive Tag

CREATE TAG DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.SENSITIVE_TAG COMMENT = 'Masking the agent names' PROPAGATE = ON_DEPENDENCY_AND_DATA_MOVEMENT;;


-----2. Create A MASKING POLICY (Name:DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCSMASKINGPOLICY )

CREATE OR REPLACE MASKING POLICY DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCSMASKINGPOLICY
AS (agentnames STRING) 
RETURNS STRING ->
  CASE
    WHEN CURRENT_ROLE() IN ('ROLE_DTP_DATAOPS', 'ACCOUNTADMIN') THEN agentnames   -- ROLE_DTP_DATAOPS should be in the exception group as it is the role will execute the dbt code
    ELSE SHA2(agentnames, 256)        -- deterministic mask so GROUP BY works
  END;

  
-----3. Attach Sensitive Tag to Masking Policy

ALTER TAG DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.SENSITIVE_TAG SET MASKING POLICY DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCSMASKINGPOLICY;


-----4. Apply the Tag to a Column (High- fully encrypted, Medium: partially encrypted, Low: No masking)

ALTER TABLE DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS MODIFY COLUMN CHECKIN_AGENT_USERNAME SET TAG SENSITIVE_TAG = 'HIGH';




-------------------------------------- --------- TESTING -------------------------------------------------------------------
---0: This will not work for upstream tables.
select checkin_agent_username, * 
from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.FZDCS_DAILY_EMAIL_DATETIME.FZDCS LIMIT 100;

---1. The column will be invisible to all groups except the ones explicitly specified.
select * from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS LIMIT 100;
 
---2. Identical agent names will be encrypted to the same value, so the distinct count of agent names remains unchanged across roles.
select count(distinct checkin_agent_username) from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS 
limit 100;

---3. Applying the same masking policy to different tables and columns will produce the same masked value. Therefore, joins using these columns as foreign keys will not be affected.
Create or replace table  DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_Agent_Names as (
with agent_names as ( select checkin_agent_username 
                    from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.FZDCS_DAILY_EMAIL_DATETIME.FZDCS
                    group by checkin_agent_username)
select ROW_NUMBER() OVER (ORDER BY checkin_agent_username DESC) AS Agent_ID, 
       checkin_agent_username 
from agent_names
);

select *  from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_Agent_Names order by agent_id;

-- Attach the tag to the column
ALTER TABLE DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_Agent_Names MODIFY COLUMN CHECKIN_AGENT_USERNAME SET TAG SENSITIVE_TAG = 'HIGH';

select *  from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_Agent_Names order by agent_id;

select * from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS f
left join DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_Agent_Names a on f.CHECKIN_AGENT_USERNAME = a.checkin_agent_username
where a.agent_id is null;

---4.Any created views will inherit the encryption.
Create or replace view DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_View as (
select f.FLIGHT_DATE,  f.checkin_agent_username as agent_names
from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS f
left join DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_Agent_Names a on f.CHECKIN_AGENT_USERNAME = a.checkin_agent_username
where agent_id < 10 
) ;

select  * from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_View limit 100; 

---5.Downstream tables will also inherit the encryption.
Create or replace table DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_Dedup as (
select f.FLIGHT_DATE,  f.checkin_agent_username as agent_names, count(*) as pax_count
from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS f
left join DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_Agent_Names a on f.CHECKIN_AGENT_USERNAME = a.checkin_agent_username
group by  f.FLIGHT_DATE,  f.checkin_agent_username 
) ;

select  * from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_Dedup limit 100; 

---6.Union operations with other tables will preserve the masking/encryption.
create OR REPLACE table DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.EKTESTDATA(
FLIGHT_DATE  date,
agent_id  varchar(20),
pax_count int);

insert INTO DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.EKTESTDATA
values('2020-01-01', '11111', 100),
      ('2020-01-01', '22222', 20);

Create or replace table DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.UCI_Test as (
select *, 'FZDCS' as data_source
from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_Dedup  
union 
select *, 'EKMACS' as data_source
from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.EKTESTDATA  
) ;


select * from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.UCI_Test
where data_source = 'EKMACS';

---7. The encryption remains effective when using the DBT script.
-- {{
--   config(
--     materialized='incremental',
--     incremental_strategy='delete+insert',
--     on_schema_change='append_new_columns', 
--     database='DTP_STAGING',
--     schema='FZDCS_DAILY_EMAIL_DATETIME'
--   )
-- }}


-- select f.FLIGHT_DATE,  f.checkin_agent_username as agent_names, count(*) as pax_count
-- from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS f
-- left join DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_Agent_Names a on f.CHECKIN_AGENT_USERNAME = a.checkin_agent_username
-- where a.Agent_ID < 500
-- group by  f.FLIGHT_DATE,  f.checkin_agent_username 

select * from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZ_DBT_Test; 

---8. If tables are dropped, the masking policy and sensitive tags must be reapplied to the new tables. 
drop table DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS ;

--- downstream tables won't be affected. 
select * from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_DEDUP;

--- But the recreated table won't have the masking policy applied
create or replace table DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS as(  
select * from  DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.FZDCS_DAILY_EMAIL_DATETIME.FZDCS limit 100);

select checkin_agent_username, * from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS;
select * from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_VIEW;

---9. When a non-privileged role creates a report, the actual data does not appear in the report, even if the role is granted the required privileges later. To make the data visible, the role (after becoming privileged) must recreate the report.

select checkin_agent_username, * from  DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS; 

--Creating the table using the role (Public) is not in the exception group list
Create or replace table DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_Dedup_Public as (
select f.FLIGHT_DATE,  f.checkin_agent_username as agent_names, count(*) as pax_count
from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS f
group by  f.FLIGHT_DATE,  f.checkin_agent_username 
) ;

--The encrypted columns won't be visible for any role groups, even the ones in exception group list. And the data is still invisible after adding the role (Public) into the exception group list. 
select * from DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_Dedup_Public;


--------------------------------------  Cleaning the tables in DEV after testing  ----------------------------------------------
Drop table DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS ;
Drop table DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_AGENT_NAMES;
Drop table DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_DEDUP;
Drop table DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.EKTESTDATA;
Drop table  DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.UCI_TEST;
Drop table  DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZ_DBT_Test;

Drop view   DTP_STAGING.FZDCS_DAILY_EMAIL_DATETIME.FZDCS_VIEW;
