"""
Sample ML training script — demonstrates how a data scientist would use
the `user_features` table to train a purchase prediction model.

Usage:
  uv run python scripts/ml_train_sample.py

Requires: psycopg2-binary, scikit-learn, pandas
"""

import os

import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report, roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler


DB_CONFIG = {
    "host": os.environ.get("POSTGRES_HOST", "localhost"),
    "port": int(os.environ.get("POSTGRES_PORT", "5432")),
    "dbname": os.environ.get("POSTGRES_DB", "warehouse"),
    "user": os.environ.get("POSTGRES_USER", "postgres"),
    "password": os.environ.get("POSTGRES_PASSWORD", "postgres"),
}


def load_features():
    import psycopg2
    conn = psycopg2.connect(**DB_CONFIG)
    query = """
        SELECT total_events, total_sessions, total_revenue,
               avg_events_per_session, avg_duration_sec,
               purchases, cart_adds, categories_viewed,
               devices_used, channels_used,
               CASE WHEN purchases > 0 THEN 1 ELSE 0 END AS label
        FROM public.user_features
        WHERE total_sessions > 0
    """
    df = pd.read_sql(query, conn)
    conn.close()
    return df


def main():
    print("Loading user features from pipeline...")
    df = load_features()
    print(f"Loaded {len(df)} user records")

    feature_cols = ["total_events", "total_sessions", "total_revenue",
                    "avg_events_per_session", "avg_duration_sec",
                    "cart_adds", "categories_viewed", "devices_used"]

    X = df[feature_cols].fillna(0)
    y = df["label"]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.3, random_state=42, stratify=y
    )

    scaler = StandardScaler()
    X_train_scaled = scaler.fit_transform(X_train)
    X_test_scaled = scaler.transform(X_test)

    model = RandomForestClassifier(n_estimators=100, random_state=42)
    model.fit(X_train_scaled, y_train)

    y_pred = model.predict(X_test_scaled)
    y_prob = model.predict_proba(X_test_scaled)[:, 1]

    print("\n=== Model Performance ===")
    print(f"ROC-AUC: {roc_auc_score(y_test, y_prob):.3f}")
    print(f"\nClassification Report:\n{classification_report(y_test, y_pred)}")

    feature_importance = sorted(zip(feature_cols, model.feature_importances_),
                                key=lambda x: x[1], reverse=True)
    print("\n=== Top Features ===")
    for name, importance in feature_importance:
        print(f"  {name}: {importance:.3f}")


if __name__ == "__main__":
    main()
