import json
import hashlib
import time
import os
import pytest
import pandas as pd
from consumer import MessageTracker, DataMerger, send_to_analytics, retry

@pytest.fixture
def tracker():
    return MessageTracker()

@pytest.fixture
def merger():
    return DataMerger()

@pytest.fixture
def cleanup_csv():
    files = ['analytics_customers.csv', 'analytics_inventory.csv']
    for f in files:
        if os.path.exists(f): os.remove(f)
    yield
    for f in files:
        if os.path.exists(f): os.remove(f)

def test_idempotency(tracker):
    body = b'{"id": "C1", "name": "John"}'
    
    assert tracker.is_duplicate(body) is False
    assert tracker.is_duplicate(body) is True
    
    body2 = b'{"id": "C2", "name": "Jane"}'
    assert tracker.is_duplicate(body2) is False

def test_merger_add_data(merger):
    c1 = {"id": "C1", "name": "John"}
    p1 = {"sku": "P1", "name": "Widget"}
    
    merger.add_customer(c1)
    merger.add_product(p1)
    
    data = merger.get_merged_data()
    assert len(data['customers']) == 1
    assert len(data['inventory']) == 1
    assert data['customers'][0]['id'] == "C1"
    assert data['inventory'][0]['sku'] == "P1"

def test_merger_should_flush_threshold(merger):
    # Threshold is 10 and has_both must be true
    for i in range(5):
        merger.add_customer({"id": f"C{i}", "name": f"User{i}"})
    
    assert merger.should_flush() is False
    
    for i in range(5):
        merger.add_product({"sku": f"P{i}", "name": f"Prod{i}"})
        
    # Total = 10 and has_both is true
    assert merger.should_flush() is True

def test_merger_should_flush_timeout(merger):
    merger.add_customer({"id": "C1", "name": "John"})
    assert merger.should_flush() is False
    
    # Simulate time passing
    merger.last_flush = time.time() - 40 
    assert merger.should_flush() is True

def test_merger_clear(merger):
    merger.add_customer({"id": "C1", "name": "John"})
    merger.clear()
    
    data = merger.get_merged_data()
    assert len(data['customers']) == 0
    assert len(data['inventory']) == 0

def test_separate_csvs(cleanup_csv):
    data = {
        "customers": [{"id": "C1", "name": "John", "email": "j@test.com"}],
        "inventory": [{"sku": "P1", "name": "Widget", "price": 10.0}]
    }
    
    send_to_analytics(data)
    
    assert os.path.exists('analytics_customers.csv')
    assert os.path.exists('analytics_inventory.csv')
    
    df_c = pd.read_csv('analytics_customers.csv')
    assert len(df_c) == 1
    assert df_c.iloc[0]['id'] == 'C1'

def test_retry_decorator():
    calls = []
    
    @retry(ValueError, tries=2, delay=0.1)
    def failing_func():
        calls.append(1)
        raise ValueError("Fail")
        
    with pytest.raises(ValueError):
        failing_func()
        
    assert len(calls) == 2
