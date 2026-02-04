import streamlit as st
import psycopg2
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime, timedelta
import time
import os

# Configuration
POSTGRES_HOST = os.getenv('POSTGRES_HOST', 'postgres')
POSTGRES_DB = os.getenv('POSTGRES_DB', 'frauddb')
POSTGRES_USER = os.getenv('POSTGRES_USER', 'frauduser')
POSTGRES_PASSWORD = os.getenv('POSTGRES_PASSWORD', 'fraudpass')

# Configuration de la page
st.set_page_config(
    page_title="Fraud Detection Dashboard",
    page_icon="🔍",
    layout="wide",
    initial_sidebar_state="expanded"
)

@st.cache_resource
def get_connection():
    """Connexion PostgreSQL (cached)"""
    try:
        return psycopg2.connect(
            host=POSTGRES_HOST,
            database=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD
        )
    except Exception as e:
        st.error(f"❌ Cannot connect to database: {e}")
        return None

def load_data(query):
    """Charger les données depuis PostgreSQL"""
    try:
        conn = get_connection()
        if conn is None:
            return pd.DataFrame()
        df = pd.read_sql_query(query, conn)
        return df
    except Exception as e:
        st.error(f"❌ Database query failed: {e}")
        st.code(query)  # Afficher la requête pour debug
        return pd.DataFrame()

def main():
    st.title("🔍 Real-Time Fraud Detection Dashboard")
    st.markdown("---")
    
    # Sidebar
    st.sidebar.header("⚙️ Settings")
    auto_refresh = st.sidebar.checkbox("Auto-refresh (10s)", value=True)
    time_range = st.sidebar.selectbox(
        "Time Range",
        ["Last Hour", "Last 6 Hours", "Last 24 Hours", "All Time"]
    )
    
    # Calculer la clause WHERE basée sur time_range
    if time_range == "Last Hour":
        time_condition = "transaction_timestamp > NOW() - INTERVAL '1 hour'"
    elif time_range == "Last 6 Hours":
        time_condition = "transaction_timestamp > NOW() - INTERVAL '6 hours'"
    elif time_range == "Last 24 Hours":
        time_condition = "transaction_timestamp > NOW() - INTERVAL '24 hours'"
    else:
        time_condition = "1=1"  # Toujours vrai = pas de filtre
    
    # === KPIs ===
    st.header("📊 Key Metrics")
    
    kpi_query = f"""
        SELECT 
            COALESCE(COUNT(*), 0) as total_transactions,
            COALESCE(SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END), 0) as fraud_count,
            COALESCE(ROUND(AVG(fraud_score)::numeric, 4), 0) as avg_fraud_score,
            COALESCE(ROUND(SUM(amount)::numeric, 2), 0) as total_amount,
            COALESCE(ROUND(SUM(CASE WHEN is_fraud THEN amount ELSE 0 END)::numeric, 2), 0) as fraud_amount
        FROM fraud_alerts
        WHERE {time_condition}
    """
    
    kpi_df = load_data(kpi_query)
    
    if not kpi_df.empty and len(kpi_df) > 0:
        # Récupérer les valeurs avec gestion des None
        total_trans = int(kpi_df['total_transactions'].iloc[0] or 0)
        fraud_count = int(kpi_df['fraud_count'].iloc[0] or 0)
        avg_score = float(kpi_df['avg_fraud_score'].iloc[0] or 0)
        total_amount = float(kpi_df['total_amount'].iloc[0] or 0)
        fraud_amount = float(kpi_df['fraud_amount'].iloc[0] or 0)
        
        # Calculer le taux de fraude
        fraud_rate = (fraud_count / total_trans * 100) if total_trans > 0 else 0
        
        # Afficher les KPIs
        col1, col2, col3, col4, col5 = st.columns(5)
        
        col1.metric("Total Transactions", f"{total_trans:,}")
        col2.metric("Fraud Detected", f"{fraud_count:,}", delta=f"{fraud_rate:.2f}%")
        col3.metric("Avg Fraud Score", f"{avg_score:.4f}")
        col4.metric("Total Amount", f"${total_amount:,.2f}")
        col5.metric("Fraud Amount", f"${fraud_amount:,.2f}", delta="-" if fraud_amount > 0 else "")
    else:
        st.warning("⚠️ No data available yet. Waiting for transactions...")
        col1, col2, col3, col4, col5 = st.columns(5)
        col1.metric("Total Transactions", "0")
        col2.metric("Fraud Detected", "0", delta="0.00%")
        col3.metric("Avg Fraud Score", "0.0000")
        col4.metric("Total Amount", "$0.00")
        col5.metric("Fraud Amount", "$0.00")
    
    st.markdown("---")
    
    # === Charts ===
    col_left, col_right = st.columns(2)
    
    with col_left:
        st.subheader("📈 Fraud Trend Over Time")
        trend_query = f"""
            SELECT 
                DATE_TRUNC('minute', transaction_timestamp) as minute,
                COUNT(*) as total,
                SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) as frauds
            FROM fraud_alerts
            WHERE {time_condition}
            GROUP BY DATE_TRUNC('minute', transaction_timestamp)
            ORDER BY minute
        """
        trend_df = load_data(trend_query)
        
        if not trend_df.empty and len(trend_df) > 0:
            fig_trend = go.Figure()
            fig_trend.add_trace(go.Scatter(
                x=trend_df['minute'],
                y=trend_df['total'],
                name='Total Transactions',
                line=dict(color='blue', width=2)
            ))
            fig_trend.add_trace(go.Scatter(
                x=trend_df['minute'],
                y=trend_df['frauds'],
                name='Frauds',
                line=dict(color='red', width=2),
                fill='tozeroy'
            ))
            fig_trend.update_layout(
                xaxis_title="Time",
                yaxis_title="Count",
                hovermode='x unified',
                height=350
            )
            st.plotly_chart(fig_trend, use_container_width=True)
        else:
            st.info("📊 No trend data available yet")
    
    with col_right:
        st.subheader("🌍 Fraud by Country")
        country_query = f"""
            SELECT 
                country,
                COUNT(*) as fraud_count,
                ROUND(AVG(fraud_score)::numeric, 4) as avg_score
            FROM fraud_alerts
            WHERE {time_condition}
              AND is_fraud = true
            GROUP BY country
            ORDER BY fraud_count DESC
            LIMIT 10
        """
        country_df = load_data(country_query)
        
        if not country_df.empty and len(country_df) > 0:
            fig_country = px.bar(
                country_df,
                x='country',
                y='fraud_count',
                color='avg_score',
                color_continuous_scale='Reds',
                labels={'fraud_count': 'Fraud Count', 'avg_score': 'Avg Score'},
                height=350
            )
            st.plotly_chart(fig_country, use_container_width=True)
        else:
            st.info("🌍 No fraud data by country yet")
    
    # === Recent Fraud Alerts ===
    st.markdown("---")
    st.subheader("🚨 Recent Fraud Alerts")
    
    recent_query = f"""
        SELECT 
            transaction_id,
            user_id,
            amount,
            merchant,
            country,
            user_home_country,
            fraud_score,
            transaction_timestamp
        FROM fraud_alerts
        WHERE {time_condition}
          AND is_fraud = true
        ORDER BY transaction_timestamp DESC
        LIMIT 20
    """
    recent_df = load_data(recent_query)
    
    if not recent_df.empty and len(recent_df) > 0:
        # Formatter le dataframe
        recent_df['amount'] = recent_df['amount'].apply(lambda x: f"${float(x):,.2f}" if x is not None else "$0.00")
        recent_df['fraud_score'] = recent_df['fraud_score'].apply(lambda x: float(x) if x is not None else 0.0)
        recent_df['transaction_timestamp'] = pd.to_datetime(recent_df['transaction_timestamp'])
        
        st.dataframe(
            recent_df,
            use_container_width=True,
            hide_index=True,
            column_config={
                "transaction_id": "Transaction ID",
                "user_id": "User",
                "amount": "Amount",
                "merchant": "Merchant",
                "country": "Country",
                "user_home_country": "Home Country",
                "fraud_score": st.column_config.ProgressColumn(
                    "Fraud Score",
                    format="%.4f",
                    min_value=0,
                    max_value=1,
                ),
                "transaction_timestamp": st.column_config.DatetimeColumn(
                    "Time",
                    format="DD/MM/YYYY HH:mm:ss"
                )
            }
        )
    else:
        st.info("ℹ️ No fraud alerts in the selected time range.")
        
        # Afficher les stats totales
        total_query = """
            SELECT 
                COUNT(*) as total_alerts,
                SUM(CASE WHEN is_fraud THEN 1 ELSE 0 END) as total_frauds
            FROM fraud_alerts
        """
        total_df = load_data(total_query)
        
        if not total_df.empty:
            total_alerts = int(total_df['total_alerts'].iloc[0] or 0)
            total_frauds = int(total_df['total_frauds'].iloc[0] or 0)
            
            if total_alerts == 0:
                st.markdown("""
                **System Status: Waiting for data...**
                
                The pipeline is starting up. Please wait a few minutes.
                
                **What to check:**
                - Producer is generating transactions: `docker-compose logs producer`
                - Processor is consuming data: `docker-compose logs processor`
                - All services are running: `docker-compose ps`
                """)
            else:
                st.markdown(f"""
                **Database contains {total_alerts} transactions ({total_frauds} frauds detected)**
                
                No frauds in the selected time range: **{time_range}**
                
                Try selecting "All Time" to see all data.
                """)
    
    # Auto-refresh
    if auto_refresh:
        time.sleep(10)
        st.rerun()

if __name__ == '__main__':
    main()