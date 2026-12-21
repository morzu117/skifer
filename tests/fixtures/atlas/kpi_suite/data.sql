CREATE TABLE exercice (date_jour DATE, mois_fiscal VARCHAR);
INSERT INTO exercice VALUES ('2025-12-29', 'P01'), ('2026-01-02', 'P01'), ('2026-01-29', 'P02');
CREATE TABLE mois_civils (date_jour DATE, mois VARCHAR);
INSERT INTO mois_civils VALUES ('2025-12-29', '2025-12'), ('2026-01-02', '2026-01');
CREATE TABLE factures (jour DATE, entite VARCHAR, statut VARCHAR, ttc DECIMAL(12,2), taxes DECIMAL(12,2), avoirs DECIMAL(12,2));
INSERT INTO factures VALUES
('2025-12-29', 'A', 'validee', 120, 20, 10), ('2026-01-02', 'A', 'validee', 65, 10, 5),
('2026-01-02', 'A', 'annulee', 900, 0, 0), ('2026-01-02', 'B', 'validee', 85, 15, 0),
('2026-01-29', 'A', 'validee', 40, 5, 0);
CREATE TABLE couts_bruts (jour DATE, entite VARCHAR, cout DECIMAL(12,2));
INSERT INTO couts_bruts VALUES ('2025-12-29', 'A', 30), ('2026-01-02', 'A', 20), ('2026-01-29', 'A', 10);
CREATE TABLE commandes_bruts (jour DATE, entite VARCHAR, commande VARCHAR);
INSERT INTO commandes_bruts VALUES ('2025-12-29', 'A', 'c1'), ('2026-01-02', 'A', 'c1'),
('2026-01-02', 'A', 'c2'), ('2026-01-02', 'B', 'c3'), ('2026-01-29', 'A', 'c4');
CREATE TABLE livraisons (jour DATE, entite VARCHAR, livree INTEGER);
INSERT INTO livraisons VALUES ('2025-12-29', 'A', 1), ('2026-01-02', 'A', 1),
('2026-01-02', 'A', 0), ('2026-01-02', 'B', 1);
