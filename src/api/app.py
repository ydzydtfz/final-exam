from flask import Flask, request, jsonify
from kafka_utils import get_producer, get_latest
from lake_utils import read_curated, read_consumption, get_anomalies
import logging

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)
allowed = ["temperature", "humidity", "pressure"]

@app.route('/api/v1/health')
def health():
    return jsonify({"status": "ok"})

@app.route('/api/v1/sensors')
def sensors():
    return jsonify(allowed)

@app.route('/api/v1/sensors/<sensor>/latest')
def latest(sensor):
    if sensor not in allowed:
        return jsonify({"error": "invalid sensor"}), 404
    msg = get_latest("sensor-events", key=sensor)
    if not msg:
        return jsonify({"error": "no data"}), 404
    return jsonify(msg)

@app.route('/api/v1/sensors/<sensor>/stats')
def stats(sensor):
    if sensor not in allowed:
        return jsonify({"error": "invalid sensor"}), 404
    days = request.args.get('days', 7, type=int)
    if days < 1 or days > 90:
        return jsonify({"error": "days 1-90"}), 400
    try:
        df = read_consumption(sensor, days)
    except Exception as e:
        app.logger.error(f"Stats error: {e}")
        return jsonify({"error": "internal error reading stats"}), 500
    if df.empty:
        return jsonify({"error": "no stats available"}), 404
    result = {
        "sensor": sensor,
        "days": days,
        "mean_avg": float(df["mean_val"].mean()) if not df["mean_val"].isnull().all() else 0,
        "total_anomalies": int(df["anom_cnt"].sum()),
        "total_obs": int(df["cnt"].sum())
    }
    return jsonify(result)

@app.route('/api/v1/anomalies')
def anomalies():
    sensor = request.args.get('sensor')
    if sensor and sensor not in allowed:
        return jsonify({"error": "bad sensor"}), 400
    limit = request.args.get('limit', 50, type=int)
    if limit <= 0 or limit > 1000:
        limit = 50
    try:
        df = get_anomalies(sensor, limit)
    except Exception as e:
        app.logger.error(f"Anomalies error: {e}")
        return jsonify({"error": "internal error reading anomalies"}), 500
    records = df.to_dict(orient='records') if not df.empty else []
    return jsonify(records)

@app.route('/api/v1/readings', methods=['POST'])
def publish():
    data = request.get_json()
    if not data:
        return jsonify({"error": "no json"}), 400
    required = ["sensor", "value", "unit", "timestamp", "source", "anomaly"]
    for f in required:
        if f not in data:
            return jsonify({"error": f"missing {f}"}), 422
    if data["sensor"] not in allowed:
        return jsonify({"error": "invalid sensor"}), 422
    prod = get_producer()
    key = data["sensor"]
    prod.send("sensor-events", key=key, value=data)
    return jsonify({"status": "ok"}), 201

@app.errorhandler(404)
def not_found(e):
    return jsonify({"error": "not found"}), 404

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)
