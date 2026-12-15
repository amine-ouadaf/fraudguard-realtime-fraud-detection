// Exécuté une seule fois, à la création du volume MongoDB.
// Prépare la base, les alertes et les catégories de risque écrites par Spark Streaming.
db = db.getSiblingDB("fraudguard");

db.createCollection("alerts");
db.alerts.createIndex({ nameOrig: 1 });
db.alerts.createIndex({ tx_id: 1 }, { sparse: true });
db.alerts.createIndex({ rules: 1 });
db.alerts.createIndex({ alert_written_at: -1 });

db.createCollection("account_risk");
db.account_risk.createIndex({ account_id: 1 }, { unique: true });
db.account_risk.createIndex({ category: 1 });

print("[mongo-init] Base fraudguard, collections alerts et account_risk prêtes.");
