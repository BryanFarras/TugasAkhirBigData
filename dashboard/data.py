"""Akses REST API dari dashboard. Dashboard tidak membaca HBase atau file secara langsung."""
import os

import requests
import streamlit as st

API_URL = os.getenv("API_URL", "http://localhost:8000/api/v1")


class ApiError(Exception):
    """API tidak bisa dihubungi atau membalas error."""


def fetch(path: str, **params) -> dict:
    query = {key: value for key, value in params.items() if value is not None}
    try:
        response = requests.get(f"{API_URL}{path}", params=query, timeout=30)
    except requests.RequestException as error:
        raise ApiError(f"API {API_URL} tidak bisa dihubungi ({type(error).__name__})") from error
    if not response.ok:
        try:
            detail = response.json()["detail"]
        except (ValueError, KeyError):
            detail = response.text[:200]
        raise ApiError(f"API membalas {response.status_code} untuk {path}: {detail}")
    return response.json()


@st.cache_data(ttl=60, show_spinner=False)
def fetch_batch(path: str, **params) -> dict:
    """Untuk hasil batch layer, yang jarang berubah. Error tidak ikut di-cache."""
    return fetch(path, **params)
