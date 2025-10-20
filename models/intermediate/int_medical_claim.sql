-- with claim_types as (
--     select 1
-- --   select
-- --     claim_id
-- --     , max(
-- --         bill_type_code is not null
-- --         or drg_code is not null
-- --         or admit_type_code is not null
-- --         or admit_source_code is not null
-- --         or discharge_disposition_code is not null
-- --         or revenue_center_code is not null
-- --     ) as is_institutional
-- --     , max(
-- --         bill_type_code is null
-- --         and drg_code is null
-- --         and admit_type_code is null
-- --         and admit_source_code is null
-- --         and discharge_disposition_code is null
-- --         and revenue_center_code is null
-- --         and place_of_service_code is not null
-- --     ) as is_professional
-- --   from mapped_claims_data
-- --   group by claim_id
-- )

-- , 
with claim_base as (
select
    {{sha_hash_512('c.id')}} as claim_id
    , row_number() over (partition by cli.claim_id order by cli.id) as claim_line_number
    , cli.id claim_line_item_id
    , 'undetermined' as claim_type --TODO: fix - using logic above CTE
    , p.mrn as person_id
    , cli.from_date
    , cli.thru_date
    , cli.place_of_service
    , cli.charge
    , cc.payer_name
    , cc.subscriber_plan
    , cc.subscriber_number
    , cp.provider_npi as rendering_provider_npi
    , cp.facility_npi
    , cp.ordering_provider_npi
    , cp.referring_provider_npi
    , cp.billing_provider_npi
    , 'Canvas' as data_source
FROM 
    {{ref('stg_canvas_claim_line_item')}} cli
    join {{ref('stg_canvas_claim')}} c
        on cli.claim_id = c.id
    join {{ref('stg_canvas_note')}} n
        on n.id = c.note_id
    join {{ref('stg_canvas_patient')}} p
        on p.id = n.patient_id
    join {{ref('stg_canvas_claim_provider')}} cp 
        on cp.claim_id = c.id
    left join {{ref('stg_canvas_claim_coverage')}} cc
      on cc.claim_id = c.id
)

, claim_dates as (
  select
    claim_id
    , min(from_date) as claim_start_date
    , max(thru_date) as claim_end_date
  from claim_base
  group by claim_id
)

, claim_line_item_diagnosis_codes as (
    WITH ranked AS (
        SELECT
            line_item_id,
            code as diagnosis_code,
            ROW_NUMBER() OVER (
            PARTITION BY line_item_id
            ORDER BY created
            ) AS rn
        FROM {{ref('stg_canvas_claim_line_item_diagnosis_code')}} cli
        )
        SELECT
        line_item_id,
        "1"  AS diagnosis_code_1,
        "2"  AS diagnosis_code_2,
        "3"  AS diagnosis_code_3,
        "4"  AS diagnosis_code_4,
        "5"  AS diagnosis_code_5,
        "6"  AS diagnosis_code_6,
        "7"  AS diagnosis_code_7,
        "8"  AS diagnosis_code_8,
        "9"  AS diagnosis_code_9,
        "10" AS diagnosis_code_10,
        "11" AS diagnosis_code_11,
        "12" AS diagnosis_code_12,
        "13" AS diagnosis_code_13,
        "14" AS diagnosis_code_14,
        "15" AS diagnosis_code_15,
        "16" AS diagnosis_code_16,
        "17" AS diagnosis_code_17,
        "18" AS diagnosis_code_18,
        "19" AS diagnosis_code_19,
        "20" AS diagnosis_code_20,
        "21" AS diagnosis_code_21,
        "22" AS diagnosis_code_22,
        "23" AS diagnosis_code_23,
        "24" AS diagnosis_code_24,
        "25" AS diagnosis_code_25
        FROM ranked
        PIVOT (
        MAX(diagnosis_code) FOR rn IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25)
        )
        ORDER BY line_item_id
)

, claim_procedure_codes as (
    WITH proc_ranked AS (
        SELECT             
            {{sha_hash_512('claim_id')}} as claim_id,
            proc_code as procedure_code,
            ROW_NUMBER() OVER (
                PARTITION BY claim_id
                ORDER BY id
            ) as rn
            FROM {{ref('stg_canvas_claim_line_item')}} cli
        )
        , created_ranked AS (
        SELECT             
            {{sha_hash_512('claim_id')}} as claim_id,
            created as proc_date,
            ROW_NUMBER() OVER (
                PARTITION BY claim_id
                ORDER BY id
            ) as rn
            FROM {{ref('stg_canvas_claim_line_item')}} cli
        )


        -- Pivot for diagnosis_code
        , pivot_code AS (
        SELECT *
        FROM proc_ranked
        PIVOT (
            MAX(procedure_code)
            FOR rn IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25)
        )
        )

        -- Pivot for diagnosis_date
        , pivot_date AS (
        SELECT *
        FROM created_ranked
        PIVOT (
            MAX(proc_date)
            FOR rn IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25)
        )
        )
    
    SELECT
        claim_id,
        c."1"  AS procedure_code_1,
        c."2"  AS procedure_code_2,
        c."3"  AS procedure_code_3,
        c."4"  AS procedure_code_4,
        c."5"  AS procedure_code_5,
        c."6"  AS procedure_code_6,
        c."7"  AS procedure_code_7,
        c."8"  AS procedure_code_8,
        c."9"  AS procedure_code_9,
        c."10" AS procedure_code_10,
        c."11" AS procedure_code_11,
        c."12" AS procedure_code_12,
        c."13" AS procedure_code_13,
        c."14" AS procedure_code_14,
        c."15" AS procedure_code_15,
        c."16" AS procedure_code_16,
        c."17" AS procedure_code_17,
        c."18" AS procedure_code_18,
        c."19" AS procedure_code_19,
        c."20" AS procedure_code_20,
        c."21" AS procedure_code_21,
        c."22" AS procedure_code_22,
        c."23" AS procedure_code_23,
        c."24" AS procedure_code_24,
        c."25" AS procedure_code_25,
        d."1"  AS procedure_date_1,
        d."2"  AS procedure_date_2,
        d."3"  AS procedure_date_3,
        d."4"  AS procedure_date_4,
        d."5"  AS procedure_date_5,
        d."6"  AS procedure_date_6,
        d."7"  AS procedure_date_7,
        d."8"  AS procedure_date_8,
        d."9"  AS procedure_date_9,
        d."10" AS procedure_date_10,
        d."11" AS procedure_date_11,
        d."12" AS procedure_date_12,
        d."13" AS procedure_date_13,
        d."14" AS procedure_date_14,
        d."15" AS procedure_date_15,
        d."16" AS procedure_date_16,
        d."17" AS procedure_date_17,
        d."18" AS procedure_date_18,
        d."19" AS procedure_date_19,
        d."20" AS procedure_date_20,
        d."21" AS procedure_date_21,
        d."22" AS procedure_date_22,
        d."23" AS procedure_date_23,
        d."24" AS procedure_date_24,
        d."25" AS procedure_date_25
    FROM pivot_code c
    JOIN pivot_date d USING (claim_id)
    ORDER BY claim_id
)

SELECT
      cast(cb.claim_id as {{ dbt.type_string() }}) as claim_id
    , cast(cb.claim_line_number as {{ dbt.type_int() }}) as claim_line_number
    , cast(cb.claim_type as {{ dbt.type_string() }}) as claim_type
    , cast(cb.person_id as {{ dbt.type_string() }}) as person_id
    , cast(cb.subscriber_number as {{ dbt.type_string() }}) as member_id
    , cast(cb.payer_name as {{ dbt.type_string() }}) as payer
    , cast(cb.subscriber_plan as {{ dbt.type_string() }}) as plan
    , try_cast(cd.claim_start_date as date) as claim_start_date
    , try_cast(cd.claim_end_date as date) as claim_end_date
    , try_cast(cb.from_date as date) as claim_line_start_date
    , try_cast(cb.thru_date as date) as claim_line_end_date
    , cast(null as date) as admission_date
    , cast(null as date) as discharge_date
    , cast(null as {{ dbt.type_string() }}) as admit_source_code
    , cast(null as {{ dbt.type_string() }}) as admit_type_code
    , cast(null as {{ dbt.type_string() }}) as discharge_disposition_code
    , cast(cb.place_of_service as {{ dbt.type_string() }}) as place_of_service_code
    , cast(null as {{ dbt.type_string() }}) as bill_type_code
    , cast(null as {{ dbt.type_string() }}) as drg_code_type
    , cast(null as {{ dbt.type_string() }}) as drg_code
    , cast(null as {{ dbt.type_string() }}) as revenue_center_code
    , cast(null as {{ dbt.type_numeric() }}) as service_unit_quantity
    , cast(null as {{ dbt.type_string() }}) as hcpcs_code
    , cast(null as {{ dbt.type_string() }}) as hcpcs_modifier_1
    , cast(null as {{ dbt.type_string() }}) as hcpcs_modifier_2
    , cast(null as {{ dbt.type_string() }}) as hcpcs_modifier_3
    , cast(null as {{ dbt.type_string() }}) as hcpcs_modifier_4
    , cast(null as {{ dbt.type_string() }}) as hcpcs_modifier_5
    , cast(cb.rendering_provider_npi as {{ dbt.type_string() }}) as rendering_npi
    , cast(null as {{ dbt.type_string() }}) as rendering_tin
    , cast(cb.billing_provider_npi as {{ dbt.type_string() }}) as billing_npi
    , cast(null as {{ dbt.type_string() }}) as billing_tin
    , cast(cb.facility_npi as {{ dbt.type_string() }}) as facility_npi
    , cast(null as date) as paid_date
    , cast(null as {{ dbt.type_numeric() }}) as paid_amount
    , cast(null as {{ dbt.type_numeric() }}) as allowed_amount
    , cast(cb.charge as {{ dbt.type_numeric() }}) as charge_amount
    , cast(null as {{ dbt.type_numeric() }}) as coinsurance_amount
    , cast(null as {{ dbt.type_numeric() }}) as copayment_amount
    , cast(null as {{ dbt.type_numeric() }}) as deductible_amount
    , cast(null as {{ dbt.type_numeric() }}) as total_cost_amount
    , cast(null as {{ dbt.type_string() }}) as diagnosis_code_type
    , cast(dc.diagnosis_code_1 as {{ dbt.type_string() }}) as diagnosis_code_1
    , cast(dc.diagnosis_code_2 as {{ dbt.type_string() }}) as diagnosis_code_2
    , cast(dc.diagnosis_code_3 as {{ dbt.type_string() }}) as diagnosis_code_3
    , cast(dc.diagnosis_code_4 as {{ dbt.type_string() }}) as diagnosis_code_4
    , cast(dc.diagnosis_code_5 as {{ dbt.type_string() }}) as diagnosis_code_5
    , cast(dc.diagnosis_code_6 as {{ dbt.type_string() }}) as diagnosis_code_6
    , cast(dc.diagnosis_code_7 as {{ dbt.type_string() }}) as diagnosis_code_7
    , cast(dc.diagnosis_code_8 as {{ dbt.type_string() }}) as diagnosis_code_8
    , cast(dc.diagnosis_code_9 as {{ dbt.type_string() }}) as diagnosis_code_9
    , cast(dc.diagnosis_code_10 as {{ dbt.type_string() }}) as diagnosis_code_10
    , cast(dc.diagnosis_code_11 as {{ dbt.type_string() }}) as diagnosis_code_11
    , cast(dc.diagnosis_code_12 as {{ dbt.type_string() }}) as diagnosis_code_12
    , cast(dc.diagnosis_code_13 as {{ dbt.type_string() }}) as diagnosis_code_13
    , cast(dc.diagnosis_code_14 as {{ dbt.type_string() }}) as diagnosis_code_14
    , cast(dc.diagnosis_code_15 as {{ dbt.type_string() }}) as diagnosis_code_15
    , cast(dc.diagnosis_code_16 as {{ dbt.type_string() }}) as diagnosis_code_16
    , cast(dc.diagnosis_code_17 as {{ dbt.type_string() }}) as diagnosis_code_17
    , cast(dc.diagnosis_code_18 as {{ dbt.type_string() }}) as diagnosis_code_18
    , cast(dc.diagnosis_code_19 as {{ dbt.type_string() }}) as diagnosis_code_19
    , cast(dc.diagnosis_code_20 as {{ dbt.type_string() }}) as diagnosis_code_20
    , cast(dc.diagnosis_code_21 as {{ dbt.type_string() }}) as diagnosis_code_21
    , cast(dc.diagnosis_code_22 as {{ dbt.type_string() }}) as diagnosis_code_22
    , cast(dc.diagnosis_code_23 as {{ dbt.type_string() }}) as diagnosis_code_23
    , cast(dc.diagnosis_code_24 as {{ dbt.type_string() }}) as diagnosis_code_24
    , cast(dc.diagnosis_code_25 as {{ dbt.type_string() }}) as diagnosis_code_25
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_1
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_2
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_3
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_4
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_5
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_6
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_7
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_8
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_9
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_10
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_11
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_12
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_13
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_14
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_15
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_16
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_17
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_18
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_19
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_20
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_21
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_22
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_23
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_24
    , cast(null as {{ dbt.type_string() }}) as diagnosis_poa_25
    , cast(null as {{ dbt.type_string() }}) as procedure_code_type
    , cast(procs.procedure_code_1 as {{ dbt.type_string() }}) as procedure_code_1
    , cast(procs.procedure_code_2 as {{ dbt.type_string() }}) as procedure_code_2
    , cast(procs.procedure_code_3 as {{ dbt.type_string() }}) as procedure_code_3
    , cast(procs.procedure_code_4 as {{ dbt.type_string() }}) as procedure_code_4
    , cast(procs.procedure_code_5 as {{ dbt.type_string() }}) as procedure_code_5
    , cast(procs.procedure_code_6 as {{ dbt.type_string() }}) as procedure_code_6
    , cast(procs.procedure_code_7 as {{ dbt.type_string() }}) as procedure_code_7
    , cast(procs.procedure_code_8 as {{ dbt.type_string() }}) as procedure_code_8
    , cast(procs.procedure_code_9 as {{ dbt.type_string() }}) as procedure_code_9
    , cast(procs.procedure_code_10 as {{ dbt.type_string() }}) as procedure_code_10
    , cast(procs.procedure_code_11 as {{ dbt.type_string() }}) as procedure_code_11
    , cast(procs.procedure_code_12 as {{ dbt.type_string() }}) as procedure_code_12
    , cast(procs.procedure_code_13 as {{ dbt.type_string() }}) as procedure_code_13
    , cast(procs.procedure_code_14 as {{ dbt.type_string() }}) as procedure_code_14
    , cast(procs.procedure_code_15 as {{ dbt.type_string() }}) as procedure_code_15
    , cast(procs.procedure_code_16 as {{ dbt.type_string() }}) as procedure_code_16
    , cast(procs.procedure_code_17 as {{ dbt.type_string() }}) as procedure_code_17
    , cast(procs.procedure_code_18 as {{ dbt.type_string() }}) as procedure_code_18
    , cast(procs.procedure_code_19 as {{ dbt.type_string() }}) as procedure_code_19
    , cast(procs.procedure_code_20 as {{ dbt.type_string() }}) as procedure_code_20
    , cast(procs.procedure_code_21 as {{ dbt.type_string() }}) as procedure_code_21
    , cast(procs.procedure_code_22 as {{ dbt.type_string() }}) as procedure_code_22
    , cast(procs.procedure_code_23 as {{ dbt.type_string() }}) as procedure_code_23
    , cast(procs.procedure_code_24 as {{ dbt.type_string() }}) as procedure_code_24
    , cast(procs.procedure_code_25 as {{ dbt.type_string() }}) as procedure_code_25
    , cast(procs.procedure_date_1 as date) as procedure_date_1
    , cast(procs.procedure_date_2 as date) as procedure_date_2
    , cast(procs.procedure_date_3 as date) as procedure_date_3
    , cast(procs.procedure_date_4 as date) as procedure_date_4
    , cast(procs.procedure_date_5 as date) as procedure_date_5
    , cast(procs.procedure_date_6 as date) as procedure_date_6
    , cast(procs.procedure_date_7 as date) as procedure_date_7
    , cast(procs.procedure_date_8 as date) as procedure_date_8
    , cast(procs.procedure_date_9 as date) as procedure_date_9
    , cast(procs.procedure_date_10 as date) as procedure_date_10
    , cast(procs.procedure_date_11 as date) as procedure_date_11
    , cast(procs.procedure_date_12 as date) as procedure_date_12
    , cast(procs.procedure_date_13 as date) as procedure_date_13
    , cast(procs.procedure_date_14 as date) as procedure_date_14
    , cast(procs.procedure_date_15 as date) as procedure_date_15
    , cast(procs.procedure_date_16 as date) as procedure_date_16
    , cast(procs.procedure_date_17 as date) as procedure_date_17
    , cast(procs.procedure_date_18 as date) as procedure_date_18
    , cast(procs.procedure_date_19 as date) as procedure_date_19
    , cast(procs.procedure_date_20 as date) as procedure_date_20
    , cast(procs.procedure_date_21 as date) as procedure_date_21
    , cast(procs.procedure_date_22 as date) as procedure_date_22
    , cast(procs.procedure_date_23 as date) as procedure_date_23
    , cast(procs.procedure_date_24 as date) as procedure_date_24
    , cast(procs.procedure_date_25 as date) as procedure_date_25
    , cast(null as {{ dbt.type_int() }}) as in_network_flag
    , cast(cb.data_source as {{ dbt.type_string() }}) as data_source
    , cast(null as {{ dbt.type_string() }}) as file_name
    , cast(null as date) as file_date
    , cast(null as {{ dbt.type_timestamp() }}) as ingest_datetime
FROM claim_base as cb
LEFT JOIN claim_dates as cd
ON cb.claim_id = cd.claim_id
LEFT JOIN claim_line_item_diagnosis_codes as dc
ON dc.line_item_id = cb.claim_line_item_id
LEFT JOIN claim_procedure_codes as procs
ON procs.claim_id = cb.claim_id