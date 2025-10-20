SELECT
    id
    , created
    , modified
    , line_item_id
    , claim_diagnosis_code_id
    , code
    , poa
    , linked
FROM {{ source('canvas', 'quality_and_revenue_lineitemdiagnosiscode') }}
WHERE
    length(code) > 0
    and linked = true