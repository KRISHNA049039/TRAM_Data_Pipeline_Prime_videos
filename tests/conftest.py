"""Shared Hypothesis strategies and pytest fixtures for TRAM Dashboard Pipeline tests."""

from datetime import datetime, timezone

import hypothesis.strategies as st
from hypothesis import settings

# Default Hypothesis profile
settings.register_profile("default", max_examples=100)
settings.load_profile("default")

VALID_APPROVAL_STAGES = [
    "camVerify",
    "camApprove",
    "accountingVerify",
    "accountingApprove",
    "financeApprove",
    "approve",
]

# --- Hypothesis Strategies ---

contract_ids = st.text(
    alphabet=st.characters(whitelist_categories=("L", "N"), whitelist_characters="-_"),
    min_size=1,
    max_size=32,
)

usernames = st.text(
    alphabet=st.characters(whitelist_categories=("L", "N"), whitelist_characters="._"),
    min_size=1,
    max_size=32,
)

geos = st.sampled_from(["US", "EU", "JP", "IN", "BR", "AU"])

timestamps = st.datetimes(
    min_value=datetime(2020, 1, 1),
    max_value=datetime(2030, 12, 31),
)

approval_stages = st.sampled_from(VALID_APPROVAL_STAGES)

arbitrary_actions = st.text(min_size=1, max_size=30)

contract_revisions = st.integers(min_value=1, max_value=10000)

sequence_numbers = st.integers(min_value=0, max_value=1_000_000)

page_sizes = st.integers(min_value=1, max_value=100)
