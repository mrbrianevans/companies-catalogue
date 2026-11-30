-- each prod216 file is a complete snapshot, so replace the table contents rather than appending.
-- expects variable 'file' to be set to the latest unloaded persons_YYYY-MM-DD.parquet file.

BEGIN
TRANSACTION;

DELETE
FROM fixedwidth.prod216_persons;

INSERT INTO fixedwidth.prod216_persons BY NAME (
    SELECT regexp_extract(getvariable('file'), '(\d{4}-\d{2}-\d{2})\.parquet$', 1)::DATE AS production_date,
           TRIM("Company Number")                                                    AS company_number,
    --TODO: map to readable enum
           NULLIF(TRIM("App Date Origin"), '')                                       AS appointment_date_origin,
    --TODO: map to readable enum
           NULLIF(TRIM("Appointment Type"), '')                                      AS appointment_type,
           NULLIF(TRIM("Person number"), '')                                         AS person_number,
           TRIM("Corporate indicator") = 'Y'                                         AS is_corporate,
           strptime(TRIM("Appointment Date"), '%Y%m%d')::DATE                    AS appointment_date,
           strptime(TRIM("Resignation Date"), '%Y%m%d')::DATE                    AS resignation_date,
           -- partial date of birth is YYYYMM
           YEAR(strptime(TRIM("Partial Date of Birth"), '%Y%m'))::SMALLINT       AS date_of_birth_year,
           MONTH(strptime(TRIM("Partial Date of Birth"), '%Y%m'))::TINYINT       AS date_of_birth_month,
           NULLIF(TRIM(Title), '')                                                   AS title,
           NULLIF(TRIM(Forenames), '')                                               AS forenames,
           NULLIF(TRIM(Surname), '')                                                 AS surname,
           NULLIF(TRIM(Honours), '')                                                 AS honours,
           NULLIF(TRIM(Care_of), '')                                                 AS care_of,
           NULLIF(TRIM(PO_box), '')                                                  AS po_box,
           NULLIF(TRIM("Person Postcode"), '')                                       AS postcode,
           NULLIF(TRIM("Address line 1"), '')                                        AS address_line_1,
           NULLIF(TRIM("Address line 2"), '')                                        AS address_line_2,
           NULLIF(TRIM(Post_town), '')                                               AS post_town,
           NULLIF(TRIM(County), '')                                                  AS county,
           NULLIF(TRIM(Country), '')                                                 AS country,
           NULLIF(TRIM(Occupation), '')                                              AS occupation,
           NULLIF(TRIM(Nationality), '')                                             AS nationality,
           NULLIF(TRIM("Resident Country"), '')                                      AS resident_country
    FROM read_parquet(getvariable('file'))
);

COMMIT;

-- mark this file and any older superseded snapshots as loaded
INSERT INTO catalogue.cc_metadata.loaded_files
SELECT file
FROM glob(getvariable('searchPath'))
WHERE file <= getvariable('file')
  AND file NOT IN ( SELECT file FROM catalogue.cc_metadata.loaded_files );
