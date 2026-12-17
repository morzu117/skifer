CREATE VIEW main.atlas_revenu_net AS
-- atlas: revenu-net v4, duckdb
WITH n01 AS (
  SELECT
    facture_id,
    entite,
    statut,
    date_facture,
    montant_ttc,
    montant_taxes,
    avoirs
  FROM main.fact_facturation
), n02 AS (
  SELECT
    facture_id,
    entite,
    statut,
    date_facture,
    montant_ttc,
    montant_taxes,
    avoirs
  FROM n01
  WHERE
    statut = 'validée'
), n03 AS (
  SELECT
    facture_id,
    entite,
    statut,
    date_facture,
    montant_ttc,
    montant_taxes,
    avoirs,
    montant_ttc - montant_taxes - avoirs AS montant_ht
  FROM n02
), cal_fiscal_nordis_month AS (
  SELECT
    period_name,
    start_date,
    end_date,
    period_value
  FROM (VALUES
    (
      'm2026_01',
      CAST('2025-12-26' AS DATE),
      CAST('2026-01-25' AS DATE),
      CAST('2026-01-01' AS DATE)
    ),
    (
      'm2026_02',
      CAST('2026-01-26' AS DATE),
      CAST('2026-02-25' AS DATE),
      CAST('2026-02-01' AS DATE)
    )) AS c(period_name, start_date, end_date, period_value)
), n04 AS (
  SELECT
    i.facture_id,
    i.entite,
    i.statut,
    i.date_facture,
    i.montant_ttc,
    i.montant_taxes,
    i.avoirs,
    i.montant_ht,
    c.period_value AS mois_fiscal
  FROM n03 AS i
  LEFT JOIN cal_fiscal_nordis_month AS c
    ON i.date_facture BETWEEN c.start_date AND c.end_date
), n05 AS (
  SELECT
    mois_fiscal,
    entite,
    SUM(montant_ht) AS revenu_net
  FROM n04
  WHERE
    entite IN ('A', 'B')
  GROUP BY
    mois_fiscal,
    entite
), chk_n04_calendar AS (
  SELECT
    COUNT(*) AS problems
  FROM n03 AS i
  WHERE
    NOT i.date_facture IS NULL
    AND NOT EXISTS(
      SELECT
        1
      FROM cal_fiscal_nordis_month AS c
      WHERE
        i.date_facture BETWEEN c.start_date AND c.end_date
    )
), atlas_guard AS (
  SELECT
    CASE
      WHEN chk_n04_calendar.problems > 0
      THEN ERROR(
        'atlas: dates hors du calendrier fiscal_nordis 2026.1 en n04 : ' || CAST(chk_n04_calendar.problems AS TEXT)
      )
    END AS failure
  FROM chk_n04_calendar
)
SELECT
  mois_fiscal,
  entite,
  revenu_net
FROM n05
WHERE
  (
    SELECT
      failure
    FROM atlas_guard
  ) IS NULL
UNION ALL
SELECT
  NULL AS mois_fiscal,
  NULL AS entite,
  NULL AS revenu_net
FROM atlas_guard
WHERE
  NOT atlas_guard.failure IS NULL;
