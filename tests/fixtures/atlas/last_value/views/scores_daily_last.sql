CREATE VIEW demo.scores_daily_last AS
SELECT ticker, CAST(scored_at AS DATE) AS day, score, 'demo' AS entite
FROM demo.scores
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY ticker, CAST(scored_at AS DATE)
    ORDER BY scored_at DESC
) = 1;
