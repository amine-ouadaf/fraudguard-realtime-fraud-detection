// Exécuté une seule fois, à la création du volume MongoDB.
// Prépare la base "fraudguard" et la collection des alertes écrites par Spark Streaming.
db = db.getSiblingDB("fraudguard");

db.createCollection("alerts");
db.alerts.createIndex({ nameOrig: 1 });
db.alerts.createIndex({ rule: 1 });
db.alerts.createIndex({ detected_at: -1 });

print("[mongo-init] Base fraudguard et collection alerts prêtes.");
