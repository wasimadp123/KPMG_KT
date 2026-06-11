{% snapshot fzdcs_workstation_area_d %}

{{
    config(
      target_schema='UNIFIEDCHECKIN',
      target_database='DTP_DATAMART',
      unique_key="coalesce(WORKSTATION_ID, 'NULL')",
      strategy='check',
      check_cols=['TERMINAL','AREA_WORKSTATION_ID','Area_Name_Xovis','Desk_Category','Airline_Product_Category','Queue_Name_Xovis','Walking_Time_Min','Effective_From','Effective_To'],
      invalidate_hard_deletes=True,
    )
}}


select WORKSTATION_ID,
       TERMINAL,
       AREA_WORKSTATION_ID,
       Area_Name_Xovis,	
       Desk_Category,	
       Airline_Product_Category,	
       Queue_Name_Xovis,	
       Walking_Time_Min,	
       Effective_From,	
       Effective_To

from {{ source('ODMP', 'FZDCS_WORKSTATION_AREA_D') }} 


{% endsnapshot %} 