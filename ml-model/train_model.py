"""
Fraud Detection ML Model Training
==================================
Ce script entraîne un modèle de Machine Learning pour détecter les fraudes.
Il utilise des données synthétiques pour créer un modèle Random Forest.
"""

import pandas as pd
import numpy as np
from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report, confusion_matrix, roc_auc_score
import joblib
import json
from datetime import datetime

# Configuration
RANDOM_STATE = 42
N_SAMPLES = 100000  # Nombre d'échantillons pour l'entraînement
FRAUD_RATE = 0.1    # 10% de transactions frauduleuses

def generate_synthetic_data(n_samples=N_SAMPLES, fraud_rate=FRAUD_RATE):
    """
    Génère des données synthétiques pour l'entraînement
    
    Features:
    - amount: Montant de la transaction
    - hour_of_day: Heure de la transaction (0-23)
    - day_of_week: Jour de la semaine (0-6)
    - country_mismatch: Pays différent du pays d'origine (0/1)
    - amount_last_5min: Montant dépensé dans les 5 dernières minutes
    - transactions_last_hour: Nombre de transactions dans la dernière heure
    - account_age_days: Âge du compte en jours
    - avg_transaction_amount: Montant moyen des transactions
    - amount_vs_avg_ratio: Ratio montant actuel / montant moyen
    """
    
    print(f"Generating {n_samples} synthetic transactions...")
    
    n_fraud = int(n_samples * fraud_rate)
    n_legit = n_samples - n_fraud
    
    # Transactions légitimes
    legit_data = {
        'amount': np.random.lognormal(mean=4, sigma=1, size=n_legit).clip(5, 500),
        'hour_of_day': np.random.randint(6, 23, size=n_legit),  # Heures normales
        'day_of_week': np.random.randint(0, 7, size=n_legit),
        'country_mismatch': np.random.choice([0, 1], size=n_legit, p=[0.95, 0.05]),
        'amount_last_5min': np.random.lognormal(mean=3, sigma=0.5, size=n_legit).clip(0, 200),
        'transactions_last_hour': np.random.poisson(lam=2, size=n_legit).clip(0, 10),
        'account_age_days': np.random.randint(30, 3650, size=n_legit),
        'avg_transaction_amount': np.random.normal(loc=150, scale=50, size=n_legit).clip(50, 300),
        'is_fraud': np.zeros(n_legit)
    }
    
    # Transactions frauduleuses (caractéristiques différentes)
    fraud_data = {
        'amount': np.random.lognormal(mean=6, sigma=1.5, size=n_fraud).clip(500, 10000),  # Montants élevés
        'hour_of_day': np.random.choice([0, 1, 2, 3, 4, 23], size=n_fraud),  # Heures inhabituelles
        'day_of_week': np.random.randint(0, 7, size=n_fraud),
        'country_mismatch': np.random.choice([0, 1], size=n_fraud, p=[0.2, 0.8]),  # Souvent pays différent
        'amount_last_5min': np.random.lognormal(mean=5, sigma=1, size=n_fraud).clip(500, 5000),  # Dépenses rapides
        'transactions_last_hour': np.random.poisson(lam=8, size=n_fraud).clip(5, 20),  # Beaucoup de transactions
        'account_age_days': np.random.randint(1, 180, size=n_fraud),  # Comptes récents
        'avg_transaction_amount': np.random.normal(loc=100, scale=30, size=n_fraud).clip(50, 200),
        'is_fraud': np.ones(n_fraud)
    }
    
    # Combiner les données
    df_legit = pd.DataFrame(legit_data)
    df_fraud = pd.DataFrame(fraud_data)
    df = pd.concat([df_legit, df_fraud], ignore_index=True)
    
    # Calculer le ratio montant actuel / montant moyen
    df['amount_vs_avg_ratio'] = df['amount'] / df['avg_transaction_amount']
    
    # Mélanger les données
    df = df.sample(frac=1, random_state=RANDOM_STATE).reset_index(drop=True)
    
    print(f"✓ Generated {len(df)} transactions ({df['is_fraud'].sum()} frauds)")
    
    return df

def train_model(df):
    """
    Entraîne un modèle Random Forest
    """
    
    print("\n" + "="*60)
    print("TRAINING FRAUD DETECTION MODEL")
    print("="*60)
    
    # Séparer features et target
    feature_columns = [
        'amount', 
        'hour_of_day', 
        'day_of_week', 
        'country_mismatch',
        'amount_last_5min', 
        'transactions_last_hour', 
        'account_age_days',
        'avg_transaction_amount',
        'amount_vs_avg_ratio'
    ]
    
    X = df[feature_columns]
    y = df['is_fraud']
    
    # Split train/test
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=RANDOM_STATE, stratify=y
    )
    
    print(f"\nTraining set: {len(X_train)} samples")
    print(f"Test set: {len(X_test)} samples")
    print(f"Fraud rate in training: {y_train.mean():.2%}")
    print(f"Fraud rate in test: {y_test.mean():.2%}")
    
    # Entraîner le modèle
    print("\nTraining Random Forest Classifier...")
    
    model = RandomForestClassifier(
        n_estimators=100,
        max_depth=10,
        min_samples_split=10,
        min_samples_leaf=5,
        random_state=RANDOM_STATE,
        n_jobs=-1,
        class_weight='balanced'  # Important pour les classes déséquilibrées
    )
    
    model.fit(X_train, y_train)
    
    print("✓ Model trained successfully!")
    
    # Évaluation
    print("\n" + "="*60)
    print("MODEL EVALUATION")
    print("="*60)
    
    # Prédictions
    y_pred = model.predict(X_test)
    y_pred_proba = model.predict_proba(X_test)[:, 1]
    
    # Métriques
    print("\nClassification Report:")
    print(classification_report(y_test, y_pred, target_names=['Legitimate', 'Fraud']))
    
    print("\nConfusion Matrix:")
    cm = confusion_matrix(y_test, y_pred)
    print(f"True Negatives:  {cm[0, 0]:,}")
    print(f"False Positives: {cm[0, 1]:,}")
    print(f"False Negatives: {cm[1, 0]:,}")
    print(f"True Positives:  {cm[1, 1]:,}")
    
    roc_auc = roc_auc_score(y_test, y_pred_proba)
    print(f"\nROC AUC Score: {roc_auc:.4f}")
    
    # Feature importance
    print("\n" + "="*60)
    print("FEATURE IMPORTANCE")
    print("="*60)
    
    feature_importance = pd.DataFrame({
        'feature': feature_columns,
        'importance': model.feature_importances_
    }).sort_values('importance', ascending=False)
    
    print(feature_importance.to_string(index=False))
    
    # Sauvegarder les métriques
    metrics = {
        'timestamp': datetime.now().isoformat(),
        'n_samples_train': len(X_train),
        'n_samples_test': len(X_test),
        'fraud_rate_train': float(y_train.mean()),
        'fraud_rate_test': float(y_test.mean()),
        'roc_auc_score': float(roc_auc),
        'confusion_matrix': {
            'true_negatives': int(cm[0, 0]),
            'false_positives': int(cm[0, 1]),
            'false_negatives': int(cm[1, 0]),
            'true_positives': int(cm[1, 1])
        },
        'feature_importance': feature_importance.to_dict('records')
    }
    
    return model, metrics, feature_columns

def save_model(model, metrics, feature_columns):
    """
    Sauvegarde le modèle et les métadonnées
    """
    
    print("\n" + "="*60)
    print("SAVING MODEL")
    print("="*60)
    
    # Sauvegarder le modèle
    model_path = 'fraud_model.pkl'
    joblib.dump(model, model_path)
    print(f"✓ Model saved to {model_path}")
    
    # Sauvegarder les feature columns
    features_path = 'feature_columns.json'
    with open(features_path, 'w') as f:
        json.dump(feature_columns, f, indent=2)
    print(f"✓ Feature columns saved to {features_path}")
    
    # Sauvegarder les métriques
    metrics_path = 'model_metrics.json'
    with open(metrics_path, 'w') as f:
        json.dump(metrics, f, indent=2)
    print(f"✓ Metrics saved to {metrics_path}")
    
    print("\n" + "="*60)
    print("✓ ALL FILES SAVED SUCCESSFULLY!")
    print("="*60)

def test_model_prediction(model, feature_columns):
    """
    Teste le modèle avec quelques exemples
    """
    
    print("\n" + "="*60)
    print("TESTING MODEL PREDICTIONS")
    print("="*60)
    
    # Transaction légitime
    legit_transaction = pd.DataFrame([{
        'amount': 85.50,
        'hour_of_day': 14,
        'day_of_week': 2,
        'country_mismatch': 0,
        'amount_last_5min': 0,
        'transactions_last_hour': 1,
        'account_age_days': 730,
        'avg_transaction_amount': 120.00,
        'amount_vs_avg_ratio': 85.50 / 120.00
    }])
    
    # Transaction frauduleuse
    fraud_transaction = pd.DataFrame([{
        'amount': 4500.00,
        'hour_of_day': 3,
        'day_of_week': 1,
        'country_mismatch': 1,
        'amount_last_5min': 3200.00,
        'transactions_last_hour': 12,
        'account_age_days': 15,
        'avg_transaction_amount': 150.00,
        'amount_vs_avg_ratio': 4500.00 / 150.00
    }])
    
    # Prédictions
    legit_pred = model.predict_proba(legit_transaction[feature_columns])[0]
    fraud_pred = model.predict_proba(fraud_transaction[feature_columns])[0]
    
    print("\n1. Legitimate Transaction Example:")
    print(f"   Amount: $85.50, Hour: 14h, Country match: Yes")
    print(f"   Fraud probability: {fraud_pred[1]:.4f}")
    print(f"   → Prediction: {'✓ LEGITIMATE' if legit_pred[1] < 0.5 else '✗ FRAUD'}")
    
    print("\n2. Fraudulent Transaction Example:")
    print(f"   Amount: $4500.00, Hour: 3h, Country match: No")
    print(f"   Fraud probability: {fraud_pred[1]:.4f}")
    print(f"   → Prediction: {'✓ FRAUD' if fraud_pred[1] > 0.5 else '✗ LEGITIMATE'}")

def main():
    """
    Pipeline complet d'entraînement
    """
    
    print("\n" + "="*60)
    print("FRAUD DETECTION ML MODEL TRAINING PIPELINE")
    print("="*60)
    print(f"Random State: {RANDOM_STATE}")
    print(f"Samples: {N_SAMPLES:,}")
    print(f"Fraud Rate: {FRAUD_RATE:.1%}")
    print("="*60)
    
    # 1. Générer les données
    df = generate_synthetic_data()
    
    # 2. Entraîner le modèle
    model, metrics, feature_columns = train_model(df)
    
    # 3. Sauvegarder
    save_model(model, metrics, feature_columns)
    
    # 4. Tester
    test_model_prediction(model, feature_columns)
    
    print("\n" + "="*60)
    print("✓ TRAINING PIPELINE COMPLETED!")
    print("="*60)
    print("\nGenerated files:")
    print("  - fraud_model.pkl (trained model)")
    print("  - feature_columns.json (feature names)")
    print("  - model_metrics.json (evaluation metrics)")
    print("\nYou can now use this model in your fraud detection pipeline!")
    print("="*60 + "\n")

if __name__ == '__main__':
    main()
    