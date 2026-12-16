import os
import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from azure.cosmos import CosmosClient
from azure.cosmos.exceptions import CosmosResourceNotFoundError
from dotenv import load_dotenv

# --------------------------------------------------
# Configuration
# --------------------------------------------------

ROOT = Path(__file__).resolve().parents[1]

load_dotenv(ROOT / "phase3_serving" / ".env")

GOLD_PATH = ROOT / "data/databricks_exports/gold_product_metrics.parquet"

COSMOS_SNAPSHOT_PATH = (
    ROOT / "phase3_serving/outputs/cosmos_documents_databricks.json"
)

st.set_page_config(
    page_title="GlobalMart | Electronics Intelligence",
    page_icon="📊",
    layout="wide"
)

LAVENDER = "#A99AF4"
MINT = "#67DCC4"
BLUE = "#729BEE"

PALETTE = [
    LAVENDER,
    MINT,
    BLUE,
    "#E6A5D4",
    "#F4C987"
]

# --------------------------------------------------
# Dashboard styling
# --------------------------------------------------

st.markdown("""
<style>
.block-container {
    padding-top: 2rem;
    padding-bottom: 2rem;
}

[data-testid="stMetric"] {
    background: linear-gradient(
        135deg, #141625, #222039
    );
    border: 1px solid #302D48;
    border-radius: 16px;
    padding: 20px;
}

[data-testid="stMetricValue"] {
    color: #D9D0FF;
}

[data-testid="stSidebar"] {
    background-color: #10111D;
}

h1, h2, h3 {
    letter-spacing: -0.5px;
}

div[data-testid="stPlotlyChart"] {
    border: 1px solid #26283B;
    border-radius: 16px;
    padding: 8px;
}

.stButton > button {
    border-radius: 10px;
}
</style>
""", unsafe_allow_html=True)

# --------------------------------------------------
# Cached data access
# --------------------------------------------------

@st.cache_data(ttl=60)
def load_gold():
    df = pd.read_parquet(GOLD_PATH)

    # Accept the count alias if the Databricks export uses it.
    if "record_count" not in df.columns and "records" in df.columns:
        df = df.rename(columns={"records": "record_count"})

    required = {
        "product_id",
        "category",
        "record_count",
        "avg_primary_metric",
        "avg_secondary_metric",
        "positive_target_rate"
    }

    missing = required - set(df.columns)

    if missing:
        raise ValueError(f"Missing Gold columns: {sorted(missing)}")

    return df


@st.cache_data(ttl=60)
def load_cosmos_snapshot():

    with open(
        COSMOS_SNAPSHOT_PATH,
        "r",
        encoding="utf-8"
    ) as file:

        documents = json.load(file)

    return {
        str(document["product_id"]): document
        for document in documents
    }


@st.cache_resource
def get_cosmos_container():

    client = CosmosClient(
        os.environ["COSMOS_ENDPOINT"],
        credential=os.environ["COSMOS_KEY"]
    )

    database = client.get_database_client(
        os.environ["COSMOS_DATABASE"]
    )

    return database.get_container_client(
        os.environ["COSMOS_CONTAINER"]
    )


@st.cache_data(ttl=60)
def lookup_product(product_id):

    container = get_cosmos_container()

    return container.read_item(
        item=product_id,
        partition_key=product_id
    )


@st.cache_data(ttl=60)
def lookup_local_product(product_id):

    documents = load_cosmos_snapshot()

    return documents.get(str(product_id))


# --------------------------------------------------
# Chart styling
# --------------------------------------------------

def style_chart(fig):

    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor="#141625",
        plot_bgcolor="#141625",
        font=dict(color="#F1F0FA"),
        margin=dict(l=20, r=20, t=40, b=20),
        legend_title_text=""
    )

    fig.update_xaxes(gridcolor="#292B3E")
    fig.update_yaxes(gridcolor="#292B3E")

    return fig


# --------------------------------------------------
# Load historical data
# --------------------------------------------------

try:

    df = load_gold()

except Exception as exc:

    st.error(
        f"Unable to load the Databricks Gold Parquet dataset: {exc}"
    )

    st.stop()


# --------------------------------------------------
# Load local snapshot
# --------------------------------------------------

try:

    snapshot = load_cosmos_snapshot()
    snapshot_available = True

except Exception:

    snapshot = {}
    snapshot_available = False


# --------------------------------------------------
# Sidebar
# --------------------------------------------------

with st.sidebar:

    st.title("GlobalMart")
    st.caption("ELECTRONICS INTELLIGENCE")

    st.divider()

    st.subheader("Dashboard filters")

    categories = sorted(df["category"].unique())

    selected = st.multiselect(
        "Product category",
        categories,
        default=categories
    )

    st.divider()

    st.subheader("Product lookup mode")

    lookup_mode = st.radio(
        "Select data source",
        [
            "Offline local snapshot",
            "Live Azure Cosmos DB"
        ],
        index=0
    )

    if lookup_mode == "Offline local snapshot":

        st.caption(
            "Uses locally preserved product documents. "
            "No Azure connection is required."
        )

    else:

        st.caption(
            "Retrieves product documents directly "
            "from Azure Cosmos DB. "
            "The live container may contain an earlier sample."
        )

    st.divider()

    st.caption("DATA SOURCES")

    st.success("Databricks Gold Parquet • Available")

    if snapshot_available:

        st.success(
            f"Databricks local snapshot • {len(snapshot):,} documents"
        )

    else:

        st.warning("Local snapshot • Unavailable")

    if lookup_mode == "Live Azure Cosmos DB":

        st.info("Cosmos DB • On-demand lookup")

    else:

        st.info("Cosmos DB • Offline demonstration")

    if st.button(
        "Refresh cached data",
        use_container_width=True
    ):

        st.cache_data.clear()
        st.cache_resource.clear()
        st.rerun()

    st.divider()

    st.caption(
        "GlobalMart Omnichannel Intelligence Platform"
    )

    st.caption(
        "6DATA006W.1 | Big Data Analytics"
    )


# --------------------------------------------------
# Filter data
# --------------------------------------------------

filtered = df[df["category"].isin(selected)].copy()

st.title("Electronics Intelligence")

st.caption(
    "Product performance, customer satisfaction "
    "and purchase intent analytics"
)

if filtered.empty:

    st.warning("Select at least one product category.")
    st.stop()


# --------------------------------------------------
# Consistent category colours
# --------------------------------------------------

CATEGORY_COLOURS = {
    category: PALETTE[index % len(PALETTE)]
    for index, category in enumerate(categories)
}


# --------------------------------------------------
# KPI calculations
# --------------------------------------------------

total_records = filtered["record_count"].sum()

average_price = (
    filtered["avg_primary_metric"]
    * filtered["record_count"]
).sum() / total_records

average_satisfaction = (
    filtered["avg_secondary_metric"]
    * filtered["record_count"]
).sum() / total_records

purchase_intent = (
    filtered["positive_target_rate"]
    * filtered["record_count"]
).sum() / total_records


# --------------------------------------------------
# KPI cards
# --------------------------------------------------

c1, c2, c3, c4 = st.columns(4)

c1.metric(
    "Total products",
    f"{filtered['product_id'].nunique():,}"
)

c2.metric(
    "Average product price",
    f"{average_price:,.2f}"
)

c3.metric(
    "Customer satisfaction",
    f"{average_satisfaction:.2f} / 5"
)

c4.metric(
    "Purchase intent rate",
    f"{purchase_intent:.1%}"
)

st.divider()


# --------------------------------------------------
# Analytical charts
# --------------------------------------------------

left, right = st.columns(2)

with left:

    st.subheader("Customer satisfaction distribution")

    distribution = (
        filtered.groupby(
            "avg_secondary_metric",
            as_index=False
        )["record_count"].sum()
    )

    full_distribution = (
        df.groupby(
            "avg_secondary_metric"
        )["record_count"].sum()
    )

    max_count = full_distribution.max()

    fig = px.bar(
        distribution,
        x="avg_secondary_metric",
        y="record_count",
        color_discrete_sequence=[LAVENDER],
        labels={
            "avg_secondary_metric":
                "Customer satisfaction (1–5)",
            "record_count": "Record count"
        }
    )

    fig.update_xaxes(
        dtick=1,
        range=[0.5, 5.5]
    )

    fig.update_yaxes(
        range=[0, max_count * 1.15]
    )

    st.plotly_chart(
        style_chart(fig),
        use_container_width=True
    )


with right:

    st.subheader("Product category distribution")

    category_counts = (
        filtered.groupby(
            "category",
            as_index=False
        )["record_count"].sum()
    )

    fig = px.pie(
        category_counts,
        names="category",
        values="record_count",
        hole=0.65,
        color="category",
        color_discrete_map=CATEGORY_COLOURS
    )

    st.plotly_chart(
        style_chart(fig),
        use_container_width=True
    )


# --------------------------------------------------
# Category performance
# --------------------------------------------------

category_summary = (
    filtered.assign(
        weighted_price=(
            filtered["avg_primary_metric"]
            * filtered["record_count"]
        ),
        weighted_intent=(
            filtered["positive_target_rate"]
            * filtered["record_count"]
        )
    )
    .groupby("category", as_index=False)
    .agg(
        records=("record_count", "sum"),
        price_total=("weighted_price", "sum"),
        intent_total=("weighted_intent", "sum")
    )
)

category_summary["average_price"] = (
    category_summary["price_total"]
    / category_summary["records"]
)

category_summary["intent_percentage"] = (
    category_summary["intent_total"]
    / category_summary["records"] * 100
)

left, right = st.columns(2)


with left:

    st.subheader("Average price by category")

    fig = px.bar(
        category_summary,
        x="category",
        y="average_price",
        color="category",
        color_discrete_map=CATEGORY_COLOURS,
        labels={
            "category": "Category",
            "average_price": "Average product price"
        }
    )

    fig.update_layout(showlegend=False)

    st.plotly_chart(
        style_chart(fig),
        use_container_width=True
    )


with right:

    st.subheader("Purchase intent by category")

    fig = px.bar(
        category_summary,
        x="category",
        y="intent_percentage",
        color_discrete_sequence=[MINT],
        labels={
            "category": "Category",
            "intent_percentage": "Purchase intent (%)"
        }
    )

    fig.update_yaxes(range=[0, 100])

    st.plotly_chart(
        style_chart(fig),
        use_container_width=True
    )


# --------------------------------------------------
# Ten lowest-rated products
# --------------------------------------------------

st.divider()

st.subheader("10 lowest-rated products")

st.caption(
    "Products requiring attention, ranked by "
    "customer satisfaction. Ties are ordered by product ID."
)

lowest = filtered.sort_values(
    ["avg_secondary_metric", "product_id"]
).head(10)

display_table = lowest[
    [
        "product_id",
        "category",
        "avg_primary_metric",
        "avg_secondary_metric"
    ]
].rename(columns={
    "product_id": "Product ID",
    "category": "Category",
    "avg_primary_metric": "Product price",
    "avg_secondary_metric": "Satisfaction (1–5)"
})

st.dataframe(
    display_table,
    hide_index=True,
    use_container_width=True,
    column_config={
        "Product price": st.column_config.NumberColumn(
            format="%.2f"
        ),
        "Satisfaction (1–5)":
            st.column_config.ProgressColumn(
                min_value=0,
                max_value=5,
                format="%.1f"
            )
    }
)


# --------------------------------------------------
# Product lookup
# --------------------------------------------------

st.divider()

st.subheader("Operational product lookup")

if lookup_mode == "Live Azure Cosmos DB":

    st.caption(
        "Retrieve an operational product document "
        "from Azure Cosmos DB using its partition key."
    )

    st.info("Current mode: Live Azure Cosmos DB")

else:

    st.caption(
        "Retrieve a product from the locally preserved "
        "document snapshot for offline demonstration."
    )

    st.info(
        "Current mode: Offline local snapshot. "
        "No live Azure request is performed."
    )


# --------------------------------------------------
# Product search
# --------------------------------------------------

search_method = st.radio(
    "Product selection method",
    ["Search available products", "Enter product ID manually"],
    horizontal=True
)

if search_method == "Search available products":

    available_ids = sorted(
        snapshot.keys(),
        key=lambda x: int(x) if x.isdigit() else float("inf")
    )

    st.caption(
        f"{len(available_ids):,} product IDs available for lookup."
    )

    product_id = st.selectbox(
        "Search or select a product",
        options=available_ids,
        index=None,
        placeholder="Type a product ID or category...",
        format_func=lambda pid: (
            f"{pid} — {snapshot[pid]['category']}"
        )
    ) or ""

else:

    product_id = st.text_input(
        "Enter product ID",
        placeholder="e.g. 10839"
    )

button_label = (
    "Search Cosmos DB"
    if lookup_mode == "Live Azure Cosmos DB"
    else "Search local snapshot"
)

if st.button(button_label):

    clean_id = product_id.strip()

    if not clean_id:

        st.warning("Please enter a product ID.")

    else:

        try:

            with st.spinner("Retrieving product..."):

                if lookup_mode == "Live Azure Cosmos DB":

                    product = lookup_product(clean_id)

                else:

                    product = lookup_local_product(clean_id)

            if product is None:

                st.warning(
                    f"Product ID {clean_id} was not found "
                    "in the local snapshot."
                )

            else:

                if lookup_mode == "Live Azure Cosmos DB":

                    st.success(
                        "Product retrieved from Azure Cosmos DB."
                    )

                else:

                    st.success(
                        "Product retrieved from the local snapshot."
                    )

                a, b, c = st.columns(3)

                a.metric(
                    "Product price",
                    f"{product['primary_metric']:,.2f}"
                )

                b.metric(
                    "Customer satisfaction",
                    f"{product['secondary_metric']:g} / 5"
                )

                c.metric(
                    "Purchase intent",
                    "Yes" if product["target_label"] == 1
                    else "No"
                )

                st.write(
                    "Category:",
                    product["category"]
                )

                st.caption(
                    f"Product ID: {product['product_id']}"
                )

                document_label = (
                    "View Cosmos DB document"
                    if lookup_mode == "Live Azure Cosmos DB"
                    else "View local snapshot document"
                )

                with st.expander(document_label):

                    st.json({
                        key: value
                        for key, value in product.items()
                        if not key.startswith("_")
                    })

        except CosmosResourceNotFoundError:

            st.warning(
                f"Product ID {clean_id} was not found "
                "in Azure Cosmos DB."
            )

        except Exception:

            if lookup_mode == "Live Azure Cosmos DB":

                st.warning(
                    "Unable to retrieve the product from Azure. "
                    "Check the connection, credentials and "
                    "firewall settings, or switch to "
                    "Offline local snapshot mode."
                )

            else:

                st.error(
                    "Unable to access the local product snapshot. "
                    "Check that cosmos_documents_databricks.json exists "
                    "in the outputs folder."
                )


# --------------------------------------------------
# Footer
# --------------------------------------------------

st.divider()

st.caption(
    "GlobalMart | Consumer Electronics Analytics "
    "• Databricks Gold data "
    "• Live Cosmos DB and offline snapshot support "
    "• Cache TTL: 60 seconds"
)