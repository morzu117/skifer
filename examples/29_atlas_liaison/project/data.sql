CREATE TABLE main.fact_facturation (
    facture_id VARCHAR, entite VARCHAR, statut VARCHAR, date_facture DATE,
    montant_ttc DECIMAL(12,2), montant_taxes DECIMAL(12,2), avoirs DECIMAL(12,2)
);
INSERT INTO main.fact_facturation VALUES
    ('1', 'A', 'validée', '2025-12-26', 120, 20, 10),
    ('2', 'A', 'validée', '2026-01-20',  60, 10,  0),
    ('3', 'A', 'validée', '2026-01-26', 100, 20,  5),
    ('4', 'B', 'validée', '2026-01-15', 240, 40, 20),
    ('5', 'A', 'annulée', '2026-01-10', 1000, 0,  0),
    ('6', 'A', NULL,      '2026-01-10',  200, 0,  0);

CREATE TABLE main.atlas_entites (entite VARCHAR PRIMARY KEY, segment VARCHAR);
INSERT INTO main.atlas_entites VALUES ('A', 'Nord'), ('B', 'Sud');
