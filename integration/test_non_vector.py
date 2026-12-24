from valkey import ResponseError
from valkey.client import Valkey
from valkey_search_test_case import ValkeySearchTestCaseBase, ValkeySearchTestCaseDebugMode
from valkeytestframework.conftest import resource_port_tracker
import json
import pytest
import random
from valkey.cluster import ValkeyCluster
from valkey_search_test_case import ValkeySearchClusterTestCase, ValkeySearchClusterTestCaseDebugMode
import struct
import time
from utils import IndexingTestHelper, compatibility_usage
from valkeytestframework.util import waiters

"""
This file contains tests for non vector (numeric and tag) queries on Hash/JSON documents in Valkey Search - in CME / CMD.
"""
# Constants for numeric and tag queries on Hash/JSON documents.
numeric_tag_index_on_hash = "FT.CREATE products ON HASH PREFIX 1 product: SCHEMA price NUMERIC rating NUMERIC category TAG"
hash_docs = [
    ["HSET", "product:1", "category", "electronics", "name", "Laptop", "price", "999.99", "rating", "4.5", "desc", "Great"],
    ["HSET", "product:2", "category", "electronics", "name", "Tablet", "price", "499.00", "rating", "4.0", "desc", "Good"],
    ["HSET", "product:3", "category", "electronics", "name", "Phone", "price", "299.00", "rating", "3.8", "desc", "Ok"],
    ["HSET", "product:4", "category", "books", "name", "Book", "price", "19.99", "rating", "4.8", "desc", "Excellent"]
]
numeric_query = ["FT.SEARCH", "products", "@price:[300 1000] @rating:[4.4 +inf]"]
expected_hash_key = b'product:1'
expected_hash_value = {
    b'name': b"Laptop",
    b'price': b'999.99',
    b'rating': b'4.5',
    b'desc': b"Great",
    b'category': b"electronics"
}

numeric_tag_index_on_json = "FT.CREATE jsonproducts ON JSON PREFIX 1 jsonproduct: SCHEMA $.category as category TAG $.price as price NUMERIC $.rating as rating NUMERIC"
json_docs = [
    ['JSON.SET', 'jsonproduct:1', '$',
            '{"category":"electronics","name":"Laptop","price":999.99,"rating":4.5,"desc":"Great"}'],
    ['JSON.SET', 'jsonproduct:2', '$',
            '{"category":"electronics","name":"Tablet","price":499.00,"rating":4.0,"desc":"Good"}'],
    ['JSON.SET', 'jsonproduct:3', '$',
            '{"category":"electronics","name":"Phone","price":299.00,"rating":3.8,"desc":"Ok"}'],
    ['JSON.SET', 'jsonproduct:4', '$',
            '{"category":"books","name":"Book","price":19.99,"rating":4.8,"desc":"Excellent"}']
]
numeric_query_on_json = [
    "FT.SEARCH", "jsonproducts",
    "@price:[300 2000] @rating:[4.4 +inf]"
]
expected_numeric_json_key = b'jsonproduct:1'
expected_numeric_json_value = {
    "category": "electronics",
    "name": "Laptop",
    "price": 999.99,
    "rating": 4.5,
    "desc": "Great"
}
numeric_tag_query_on_json = [
    "FT.SEARCH", "jsonproducts",
    "@category:{books} @price:[10 30] @rating:[4.7 +inf]"
]
expected_numeric_tag_json_key = b'jsonproduct:4'
expected_numeric_tag_json_value = {
    "category": "books",
    "name": "Book",
    "price": 19.99,
    "rating": 4.8,
    "desc": "Excellent"
}

categories = ["electronics", "books"]

aggregate_complex_hash_docs = [
    ["HSET", f"product:{i+100}", "price", str(i + 1), "rating", str((i % 100) + 1.0), "category", categories[i % len(categories)]]
    for i in range(1000)
]

aggregate_complex_json_docs = [
    ["JSON.SET", f"jsonproduct:{i+100}", "$",
     json.dumps({"price": i + 1, "rating": (i % 100) + 1.0, "category": categories[i % len(categories)]})]
    for i in range(1000)
]

def create_indexes(client: Valkey):
    """
        Create the necessary indexes for numeric and tag queries on Hash/JSON documents.
    """
    assert client.execute_command(numeric_tag_index_on_hash) == b"OK"
    assert client.execute_command(numeric_tag_index_on_json) == b"OK"

def validate_non_vector_queries(client: Valkey):
    """
        Common validation for numeric and tag queries on Hash/JSON documents.
    """
    # Validate a numeric query on Hash documents.
    result = client.execute_command(*numeric_query)
    assert len(result) == 3
    assert result[0] == 1  # Number of documents found
    assert result[1] == expected_hash_key
    document = result[2]
    doc_fields = dict(zip(document[::2], document[1::2]))
    assert doc_fields == expected_hash_value
    # Test NOCONTENT on Hash documents
    result = client.execute_command(*(numeric_query + ["NOCONTENT"]))
    assert len(result) == 2
    assert result[0] == 1  # Number of documents found
    assert result[1] == expected_hash_key  # Only key, no content
    # Validate a numeric query on JSON documents.
    result = client.execute_command(*numeric_query_on_json)
    assert len(result) == 3
    assert result[0] == 1  # Number of documents found
    assert result[1] == expected_numeric_json_key
    json_data = result[2]
    assert json_data[0] == b'$'  # Check JSON path
    doc = json.loads(json_data[1].decode('utf-8'))
    for key, value in expected_numeric_json_value.items():
        assert key in doc, f"Key '{key}' not found in the document"
        assert doc[key] == value, f"Expected {key}={value}, got {key}={doc[key]}"
    assert set(doc.keys()) == set(expected_numeric_json_value.keys()), "Document contains unexpected fields"
    # Test NOCONTENT on JSON documents
    result = client.execute_command(*(numeric_query_on_json + ["NOCONTENT"]))
    assert len(result) == 2
    assert result[0] == 1  # Number of documents found
    assert result[1] == expected_numeric_json_key  # Only key, no content
    # Validate that a tag + numeric query on JSON document works.
    result = client.execute_command(*numeric_tag_query_on_json)
    assert len(result) == 3
    assert result[0] == 1  # Number of documents found
    assert result[1] == expected_numeric_tag_json_key
    json_data = result[2]
    assert json_data[0] == b'$'  # Check JSON path
    doc = json.loads(json_data[1].decode('utf-8'))
    for key, value in expected_numeric_tag_json_value.items():
        assert key in doc, f"Key '{key}' not found in the document"
        assert doc[key] == value, f"Expected {key}={value}, got {key}={doc[key]}"
    assert set(doc.keys()) == set(expected_numeric_tag_json_value.keys()), "Document contains unexpected fields"

def validate_limit_queries(client: Valkey):
    """
        Test LIMIT functionality on non-vector queries.
    """
    # Test LIMIT 0 2 - get first 2 results
    result = client.execute_command("FT.SEARCH", "products", "@price:[0 +inf]", "LIMIT", "0", "2")
    assert result[0] == 4  # Total count
    assert len(result) == 5  # 1 count + 2 docs (key + content each)
    # Test LIMIT 1 1 - skip first, get next 1
    result = client.execute_command("FT.SEARCH", "products", "@price:[0 +inf]", "LIMIT", "1", "1")
    assert result[0] == 4  # Total count
    assert len(result) == 3  # 1 count + 1 doc (key + content)
    # Test LIMIT with NOCONTENT
    result = client.execute_command("FT.SEARCH", "products", "@price:[0 +inf]", "LIMIT", "0", "2", "NOCONTENT")
    assert result[0] == 4  # Total count
    assert len(result) == 3  # 1 count + 2 keys only
    # Test LIMIT 0 0 - no results
    result = client.execute_command("FT.SEARCH", "products", "@price:[0 +inf]", "LIMIT", "0", "0")
    assert result[0] == 4  # Total count only
    assert len(result) == 1

def validate_bare_wildcard_queries(client: Valkey):
    """
        Test bare '*' match-all behavior for non-vector FT.SEARCH in DIALECT 2.
    """
    result = client.execute_command("FT.SEARCH", "products", "*", "DIALECT", "2")
    assert result[0] == 4

    result = client.execute_command("FT.SEARCH", "products", "*", "NOCONTENT", "DIALECT", "2")
    assert result[0] == 4
    assert len(result) == 5

    result = client.execute_command("FT.SEARCH", "products", "*", "LIMIT", "0", "2", "NOCONTENT", "DIALECT", "2")
    assert result[0] == 4
    assert len(result) == 3

    result = client.execute_command("FT.SEARCH", "products", "*", "SORTBY", "price", "ASC", "NOCONTENT", "DIALECT", "2")
    assert result[0] == 4
    assert len(result) == 5

def create_numeric_sortby_data(index_client: Valkey, data_client):
    """
        30 docs priced 10..300, inserted out of price order, plus one doc
        without a price and one whose price does not parse.
    """
    assert index_client.execute_command(
        "FT.CREATE", "sortby_idx", "ON", "HASH", "PREFIX", "1", "sb:",
        "SCHEMA", "price", "NUMERIC", "category", "TAG") == b"OK"
    order = list(range(30))
    random.Random(7).shuffle(order)
    for i in order:
        data_client.execute_command(
            "HSET", f"sb:{i}", "category", "all", "price", str((i + 1) * 10))
    data_client.execute_command("HSET", "sb:missing", "category", "all")
    data_client.execute_command(
        "HSET", "sb:bad", "category", "all", "price", "N/A")

def validate_numeric_sortby_queries(client: Valkey):
    """
        A numeric SORTBY is trimmed in the background by the index value; every
        page must match a full sort. The index cannot order sb:missing or
        sb:bad, so they reach the final sort untrimmed and keep its rules: both
        sort last in either order, the unparsable value before the missing
        field. Under emulate-release >= 1.3.0 sb:bad is not indexed at all.
    """
    def page(order, offset, count):
        result = client.execute_command(
            "FT.SEARCH", "sortby_idx", "@category:{all}", "SORTBY", "price",
            order, "LIMIT", str(offset), str(count), "RETURN", "1", "price")
        # A doc without a price returns no fields.
        return [(key, fields[1] if fields else None) for key, fields in
                zip(result[1::2], result[2::2])]

    release = client.execute_command(
        "CONFIG", "GET", "search.emulate-release")[1].decode()
    bad_indexed = tuple(map(int, release.split("."))) < (1, 3, 0)
    priced = [(f"sb:{i}".encode(), str((i + 1) * 10).encode())
              for i in range(30)]
    bad = [(b"sb:bad", b"N/A")] if bad_indexed else []
    missing = [(b"sb:missing", None)]
    expected = {"ASC": priced + bad + missing,
                "DESC": priced[::-1] + bad + missing}
    for order, docs in expected.items():
        for offset, count in ((0, 3), (5, 3), (28, 5), (29, 5)):
            assert page(order, offset, count) == docs[offset:offset + count], \
                f"{order} LIMIT {offset} {count}"

def validate_numeric_sortby_refills_dropped_candidates(clients, data_client,
                                                       multi=False):
    """
        The 20 cheapest of 30 docs expire while active expiry is off, so they
        stay indexed until content loading finds them expired. That drops every
        candidate the background trim kept for LIMIT 0 5; the page must still
        be filled from the ones it trimmed. Then only the cheapest remaining
        doc expires: LIMIT 1 1 must skip it before applying the offset, so the
        offset counts only valid docs. Inside MULTI the query runs
        synchronously, which resolves content on a separate path.
    """
    def search(offset, count):
        args = ["FT.SEARCH", "ttl_idx", "@category:{all}", "SORTBY", "price",
                "ASC", "LIMIT", str(offset), str(count), "NOCONTENT"]
        if multi:
            pipe = clients[0].pipeline(transaction=True)
            pipe.execute_command(*args)
            return pipe.execute()[0][1:]
        return clients[0].execute_command(*args)[1:]

    for c in clients:
        assert c.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", "0") == b"OK"
    try:
        assert clients[0].execute_command(
            "FT.CREATE", "ttl_idx", "ON", "HASH", "PREFIX", "1", "ttl:",
            "SCHEMA", "price", "NUMERIC", "category", "TAG") == b"OK"
        for i in range(30):
            data_client.execute_command(
                "HSET", f"ttl:{i}", "category", "all",
                "price", str((i + 1) * 10))
        # Docs without a price reach the final sort untrimmed; they must not
        # count toward filling the page in place of the dropped priced ones.
        for i in range(10):
            data_client.execute_command(
                "HSET", f"ttl:unpriced{i}", "category", "all")
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            clients, "ttl_idx")
        for i in range(20):
            data_client.execute_command("PEXPIRE", f"ttl:{i}", "1")
        time.sleep(0.1)
        assert search(0, 5) == [f"ttl:{i}".encode() for i in range(20, 25)]
        data_client.execute_command("PEXPIRE", "ttl:20", "1")
        time.sleep(0.1)
        assert search(1, 1) == [b"ttl:22"]
    finally:
        for c in clients:
            c.execute_command("DEBUG", "SET-ACTIVE-EXPIRE", "1")

def create_bulk_data_standalone(client: Valkey):
    """
        Create bulk data for standalone testing.
    """
    bulk_index = "FT.CREATE bulk_products ON HASH PREFIX 1 bulk_product: SCHEMA price NUMERIC category TAG rating NUMERIC"
    assert client.execute_command(bulk_index) == b"OK"
    # Insert 2500 documents with varying prices and categories
    for i in range(2500):
        price = 10 + (i * 2)  # Prices from 10 to 5008
        category = "cat" + str(i % 10)  # 10 different categories
        rating = 3.0 + (i % 3)  # Ratings 3.0, 4.0, 5.0
        client.execute_command("HSET", f"bulk_product:{i}", "price", str(price), "category", category, "rating", str(rating))

def create_bulk_data_cluster(index_client: Valkey, data_client):
    """
        Create bulk data for cluster testing.
    """
    bulk_index = "FT.CREATE bulk_products ON HASH PREFIX 1 bulk_product: SCHEMA price NUMERIC category TAG rating NUMERIC"
    assert index_client.execute_command(bulk_index) == b"OK"
    # Insert 2500 documents with varying prices and categories
    for i in range(2500):
        price = 10 + (i * 2)  # Prices from 10 to 5008
        category = "cat" + str(i % 10)  # 10 different categories
        rating = 3.0 + (i % 3)  # Ratings 3.0, 4.0, 5.0
        data_client.execute_command("HSET", f"bulk_product:{i}", "price", str(price), "category", category, "rating", str(rating))

def validate_buffer_multiplier_config(client: Valkey):
    """
        Test search result buffer multiplier configuration validation.
    """
    import pytest
    # Test valid positive values
    assert client.execute_command("CONFIG SET search.search-result-buffer-multiplier 2.5") == b"OK"
    assert client.execute_command("CONFIG SET search.search-result-buffer-multiplier 1.2") == b"OK"
    # Test that values outside range are rejected
    with pytest.raises(ResponseError):
        client.execute_command("CONFIG SET search.search-result-buffer-multiplier -1.0")
    with pytest.raises(ResponseError):
        client.execute_command("CONFIG SET search.search-result-buffer-multiplier 0.5")
    with pytest.raises(ResponseError):
        client.execute_command("CONFIG SET search.search-result-buffer-multiplier 1001.0")
    # Test that invalid strings are rejected
    with pytest.raises(ResponseError):
        client.execute_command("CONFIG SET search.search-result-buffer-multiplier invalid")

def validate_bulk_limit_queries(client: Valkey):
    """
        Test bulk operations with various LIMIT and OFFSET combinations to validate background limit changes.
    """
    validate_buffer_multiplier_config(client)
    assert client.execute_command("CONFIG SET search.search-result-buffer-multiplier 1.2") == b"OK"
    # Test various limit/offset combinations
    test_cases = [
        (0, 100),    # First 100 results
        (500, 50),   # 50 results starting from position 500
        (1000, 100), # 100 results starting from position 1000
        (2400, 200), # Last 100 results (should only return 100)
        (0, 1000),   # Large batch
        (2500, 10),  # Offset beyond available data
    ]
    for offset, limit in test_cases:
        # Test with content
        result = client.execute_command("FT.SEARCH", "bulk_products", "@price:[0 +inf]", "LIMIT", str(offset), str(limit))
        total_count = result[0]
        assert total_count == 2500  # Always should report total count
        expected_results = min(limit, max(0, 2500 - offset))
        actual_results = (len(result) - 1) // 2  # Subtract count, divide by 2 for key+content pairs
        assert actual_results == expected_results, f"Offset {offset}, Limit {limit}: expected {expected_results}, got {actual_results}"
        # Test with NOCONTENT
        result_nocontent = client.execute_command("FT.SEARCH", "bulk_products", "@price:[0 +inf]", "LIMIT", str(offset), str(limit), "NOCONTENT")
        assert result_nocontent[0] == 2500  # Total count
        actual_keys = len(result_nocontent) - 1  # Subtract count
        assert actual_keys == expected_results, f"NOCONTENT Offset {offset}, Limit {limit}: expected {expected_results}, got {actual_keys}"
    
    # Test filtered queries with limits
    result = client.execute_command("FT.SEARCH", "bulk_products", "@category:{cat0}", "LIMIT", "0", "50")
    assert result[0] == 250  # Should find 250 documents in cat0 (2500/10)
    assert (len(result) - 1) // 2 == 50  # Should return 50 results
    
    # Test with complex filter and offset
    result = client.execute_command("FT.SEARCH", "bulk_products", "@price:[100 500] @rating:[4.0 +inf]", "LIMIT", "2", "3")
    total_count = result[0]
    actual_results = (len(result) - 1) // 2
    assert actual_results <= 3  # Should return at most 3 results
    assert actual_results == min(3, max(0, total_count - 2))  # Respect offset of 2

def validate_tag_and_negate_queries(client: Valkey):
    """
        Test TAG and negated TAG queries using the bulk_products index (2500 docs, 10 categories).
        Reuses the bulk data created by create_bulk_data_standalone: category = "cat0".."cat9",
        each with 250 docs.
    """
    # Exact tag match
    result = client.execute_command("FT.SEARCH", "bulk_products", "@category:{cat0}", "NOCONTENT", "LIMIT", "0", "0")
    assert result[0] == 250

    # Tag OR
    result = client.execute_command("FT.SEARCH", "bulk_products", "@category:{cat0|cat1}", "NOCONTENT", "LIMIT", "0", "0")
    assert result[0] == 500

    # Nonexistent tag
    result = client.execute_command("FT.SEARCH", "bulk_products", "@category:{nonexistent}", "NOCONTENT", "LIMIT", "0", "0")
    assert result[0] == 0

    # Negate single category: 2500 - 250 = 2250
    result = client.execute_command("FT.SEARCH", "bulk_products", "-@category:{cat0}", "NOCONTENT", "LIMIT", "0", "0")
    assert result[0] == 2250

    # Negate two categories: 2500 - 500 = 2000
    result = client.execute_command("FT.SEARCH", "bulk_products", "-@category:{cat0|cat1}", "NOCONTENT", "LIMIT", "0", "0")
    assert result[0] == 2000

    # Positive tag AND negate: cat0 AND NOT rating=3.0
    # cat0 = 250 docs. rating cycles 3.0/4.0/5.0, so 1/3 of cat0 has rating 3.0.
    # cat0 docs are at indices 0,10,20,...2490. rating=3.0 when i%3==0.
    # cat0 AND rating=3.0: i%10==0 AND i%3==0 => i%30==0 => 84 docs (0..2490 step 30 = 83+1=84)
    # Result: 250 - 84 = 166
    result = client.execute_command("FT.SEARCH", "bulk_products", "@category:{cat0} @rating:[4.0 +inf]", "NOCONTENT", "LIMIT", "0", "0")
    assert result[0] == 166, f"Expected 166, got {result[0]}"

    # Negate with LIMIT pagination
    result = client.execute_command("FT.SEARCH", "bulk_products", "-@category:{cat0}", "NOCONTENT", "LIMIT", "0", "50")
    assert result[0] == 2250
    assert len(result) - 1 == 50

def validate_aggregate_queries(client: Valkey):
    """
        Test FT.AGGREGATE with numeric and tag queries.
    """
    # Tag filter
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@category:{electronics}",
        "LOAD", "1", "price",
        "APPLY", "@price*2", "AS", "double_price"
    )
    assert result[0] == 3
    # Numeric filter
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[100 500]",
        "LOAD", "1", "category"
    )
    assert result[0] == 2

    for command in (
        ("FT.AGGREGATE", "products", "@price:[1 +inf]", "APPLY", "", "AS", "result"),
        ("FT.AGGREGATE", "products", "@price:[1 +inf]", "FILTER", ""),
    ):
        with pytest.raises(ResponseError, match=r"Invalid or missing expression"):
            client.execute_command(*command)

def collect_hash_dataset_values(dataset, field, predicate=lambda fields: True):
    """
        Return the encoded values for `field` from HSET-style dataset rows that
        satisfy `predicate`.
    """
    values = []
    for doc in dataset:
        assert doc[0] == "HSET"
        fields = dict(zip(doc[2::2], doc[3::2]))
        if field in fields and predicate(fields):
            values.append(fields[field].encode("utf-8"))
    return values


def extract_sample(result, alias=b'sample'):
    """
        Extract a RANDOM_SAMPLE array from a single FT.AGGREGATE row.
    """
    assert result[0] == 1
    row = dict(zip(result[1][::2], result[1][1::2]))
    assert alias in row
    sample = row[alias]
    assert isinstance(sample, list)
    return sample


def assert_random_sample_matches_dataset(
    sample,
    expected_values,
    expected_size=None,
    exact_values=False,
    normalize=lambda value: value,
):
    """
        Validate that RANDOM_SAMPLE output is drawn from the supplied dataset.
    """
    expected_set = {normalize(value) for value in expected_values}
    sample_set = {normalize(value) for value in sample}
    assert sample_set.issubset(expected_set)
    if expected_size is not None:
        assert len(sample) == expected_size
    if exact_values:
        assert sample_set == expected_set
        assert len(sample) == len(expected_values)


def validate_random_sample_error_queries(client: Valkey):
    """
        Test FT.AGGREGATE RANDOM_SAMPLE error handling through the command path.
    """
    error_cases = [
        (
            ("FT.AGGREGATE", "products", "@price:[1 1000]", "LOAD", "2", "__key", "price",
             "GROUPBY", "1", "@category", "REDUCE", "RANDOM_SAMPLE", "0", "AS", "sample"),
            r"incorrect number of arguments",
        ),
        (
            ("FT.AGGREGATE", "products", "@price:[1 1000]", "LOAD", "2", "__key", "price",
             "GROUPBY", "1", "@category", "REDUCE", "RANDOM_SAMPLE", "1", "@price", "AS", "sample"),
            r"incorrect number of arguments",
        ),
        (
            ("FT.AGGREGATE", "products", "@price:[1 1000]", "LOAD", "2", "__key", "price",
             "GROUPBY", "1", "@category", "REDUCE", "RANDOM_SAMPLE", "2", "@price", "invalid", "AS", "sample"),
            r"(sample size must be a non-negative integer constant|Invalid or missing expression)",
        ),
        (
            ("FT.AGGREGATE", "products", "@price:[1 1000]", "LOAD", "2", "__key", "price",
             "GROUPBY", "1", "@category", "REDUCE", "RANDOM_SAMPLE", "2", "@price", "1.5", "AS", "sample"),
            r"sample size must be a non-negative integer constant",
        ),
        (
            ("FT.AGGREGATE", "products", "@price:[1 1000]", "LOAD", "2", "__key", "price",
             "GROUPBY", "1", "@category", "REDUCE", "RANDOM_SAMPLE", "2", "@price", "-1", "AS", "sample"),
            r"sample size must be a non-negative integer constant",
        ),
        (
            ("FT.AGGREGATE", "products", "@price:[1 1000]", "LOAD", "2", "__key", "price",
             "GROUPBY", "1", "@category", "REDUCE", "RANDOM_SAMPLE", "2", "@price", "1001", "AS", "sample"),
            r"sample size must be <= 1000",
        ),
        (
            ("FT.AGGREGATE", "products", "@price:[1 1000]", "LOAD", "2", "__key", "price",
             "GROUPBY", "1", "@category", "REDUCE", "RANDOM_SAMPLE", "2", "@price", "10000", "AS", "sample"),
            r"sample size must be <= 1000",
        ),
    ]

    for command, pattern in error_cases:
        with pytest.raises(ResponseError, match=pattern):
            client.execute_command(*command)


def validate_random_sample_queries(client: Valkey, dataset):
    """
        Test FT.AGGREGATE with RANDOM_SAMPLE reducer.
    """
    all_prices = collect_hash_dataset_values(dataset, "price")
    prices_1_to_100 = collect_hash_dataset_values(
        dataset, "price", lambda fields: 1 <= int(fields["price"]) <= 100
    )
    prices_1_to_10 = collect_hash_dataset_values(
        dataset, "price", lambda fields: 1 <= int(fields["price"]) <= 10
    )
    prices_1_to_5 = collect_hash_dataset_values(
        dataset, "price", lambda fields: 1 <= int(fields["price"]) <= 5
    )
    ratings_1_to_100 = collect_hash_dataset_values(
        dataset, "rating", lambda fields: 1 <= int(fields["price"]) <= 100
    )
    categories_in_range = collect_hash_dataset_values(
        dataset, "category", lambda fields: 1 <= int(fields["price"]) <= 100
    )
    ratings_50_to_60 = collect_hash_dataset_values(
        dataset, "rating", lambda fields: 50 <= int(fields["price"]) <= 60
    )
    prices_by_category = {
        category: collect_hash_dataset_values(
            dataset,
            "price",
            lambda fields, expected=category: fields["category"] == expected,
        )
        for category in {value.decode("utf-8") for value in categories_in_range}
    }

    # 1. Basic RANDOM_SAMPLE functionality
    # Use APPLY to create a constant field for grouping all records together
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "1", "price",
        "APPLY", "1", "AS", "all",
        "GROUPBY", "1", "@all",
        "REDUCE", "RANDOM_SAMPLE", "2", "@price", "5", "AS", "sample"
    )
    sample = extract_sample(result)
    assert_random_sample_matches_dataset(sample, all_prices, expected_size=5)
    
    # 2. RANDOM_SAMPLE with various sample sizes
    # Sample size smaller than group size
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 100]",
        "LOAD", "1", "price",
        "APPLY", "1", "AS", "all",
        "GROUPBY", "1", "@all",
        "REDUCE", "RANDOM_SAMPLE", "2", "@price", "10", "AS", "sample"
    )
    sample = extract_sample(result)
    assert_random_sample_matches_dataset(sample, prices_1_to_100, expected_size=10)

    # Sample size exactly equal to the group size.
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 10]",
        "LOAD", "1", "price",
        "APPLY", "1", "AS", "all",
        "GROUPBY", "1", "@all",
        "REDUCE", "RANDOM_SAMPLE", "2", "@price", "10", "AS", "sample"
    )
    sample = extract_sample(result)
    assert_random_sample_matches_dataset(
        sample, prices_1_to_10, expected_size=10, exact_values=True
    )
    
    # Sample size larger than group size
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 5]",
        "LOAD", "1", "price",
        "APPLY", "1", "AS", "all",
        "GROUPBY", "1", "@all",
        "REDUCE", "RANDOM_SAMPLE", "2", "@price", "100", "AS", "sample"
    )
    sample = extract_sample(result)
    assert_random_sample_matches_dataset(
        sample, prices_1_to_5, expected_size=5, exact_values=True
    )
    
    # Sample size = 0 (empty array)
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 100]",
        "LOAD", "1", "price",
        "APPLY", "1", "AS", "all",
        "GROUPBY", "1", "@all",
        "REDUCE", "RANDOM_SAMPLE", "2", "@price", "0", "AS", "sample"
    )
    sample = extract_sample(result)
    assert len(sample) == 0  # Should be empty
    
    # 3. Multiple RANDOM_SAMPLE reducers in same query
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 100]",
        "LOAD", "2", "price", "rating",
        "APPLY", "1", "AS", "all",
        "GROUPBY", "1", "@all",
        "REDUCE", "RANDOM_SAMPLE", "2", "@price", "5", "AS", "price_sample",
        "REDUCE", "RANDOM_SAMPLE", "2", "@rating", "5", "AS", "rating_sample"
    )
    assert result[0] == 1
    row = dict(zip(result[1][::2], result[1][1::2]))
    assert b'price_sample' in row
    assert b'rating_sample' in row
    price_sample = row[b'price_sample']
    rating_sample = row[b'rating_sample']
    assert isinstance(price_sample, list)
    assert isinstance(rating_sample, list)
    assert len(price_sample) == 5
    assert len(rating_sample) == 5
    assert set(price_sample).issubset(set(prices_1_to_100))
    assert_random_sample_matches_dataset(
        rating_sample,
        ratings_1_to_100,
        expected_size=5,
        normalize=lambda value: float(value),
    )
    # Samples should be independent (different values)
    assert price_sample != rating_sample
    
    # 4. RANDOM_SAMPLE with GROUPBY operations
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "2", "price", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "RANDOM_SAMPLE", "2", "@price", "10", "AS", "sample"
    )
    assert result[0] == 2  # Two categories: electronics and books
    for i in range(1, len(result)):
        row = dict(zip(result[i][::2], result[i][1::2]))
        assert b'category' in row
        assert b'sample' in row
        sample = row[b'sample']
        assert isinstance(sample, list)
        assert len(sample) == 10  # Each group should have 10 samples
        category = row[b'category'].decode("utf-8")
        assert set(sample).issubset(set(prices_by_category[category]))
    
    # 5. RANDOM_SAMPLE with numeric fields
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 100]",
        "LOAD", "1", "price",
        "APPLY", "1", "AS", "all",
        "GROUPBY", "1", "@all",
        "REDUCE", "RANDOM_SAMPLE", "2", "@price", "5", "AS", "sample"
    )
    sample = extract_sample(result)
    assert_random_sample_matches_dataset(sample, prices_1_to_100, expected_size=5)
    for val in sample:
        float(val)  # Should be convertible to float
    
    # 6. RANDOM_SAMPLE with string fields
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 100]",
        "LOAD", "1", "category",
        "APPLY", "1", "AS", "all",
        "GROUPBY", "1", "@all",
        "REDUCE", "RANDOM_SAMPLE", "2", "@category", "5", "AS", "sample"
    )
    sample = extract_sample(result)
    assert_random_sample_matches_dataset(sample, categories_in_range, expected_size=5)
    
    # 7. RANDOM_SAMPLE with nil-skipping (sparsely populated field)
    # Add documents without a rating field, then sample @rating — documents
    # missing the field should be excluded from the sample.
    client.execute_command(
        "HSET", "product:no_rating_1", "price", "50", "category", "books"
    )
    client.execute_command(
        "HSET", "product:no_rating_2", "price", "60", "category", "books"
    )
    time.sleep(0.5)  # Allow indexing
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[50 60]",
        "LOAD", "1", "rating",
        "APPLY", "1", "AS", "all",
        "GROUPBY", "1", "@all",
        "REDUCE", "RANDOM_SAMPLE", "2", "@rating", "10", "AS", "sample"
    )
    sample = extract_sample(result)
    # Only docs with rating values should appear; the no-rating docs are skipped.
    assert len(sample) <= len(ratings_50_to_60)
    assert_random_sample_matches_dataset(
        sample,
        ratings_50_to_60,
        normalize=lambda value: float(value),
    )

def validate_aggregate_complex_queries(client: Valkey):
    """
        Test complex FT.AGGREGATE queries with numeric and tag.
    """
    # 1. SORTBY DESC with LIMIT
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[0,1000]",
        "LOAD", "1", "price",
        "SORTBY", "2", "@price", "DESC",
        "LIMIT", "0", "3"
    )
    assert result[0] == 3
    assert result[1][1] == b'1000'
    assert result[2][1] == b'999'
    assert result[3][1] == b'998'

    # 2. SORTBY ASC with LIMIT
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[0 1000]",
        "LOAD", "1", "price",
        "SORTBY", "2", "@price", "ASC",
        "LIMIT", "0", "3"
    )
    assert result[0] == 3
    assert result[1][1] == b'1'
    assert result[2][1] == b'2'
    assert result[3][1] == b'3'

    # 3. SORTBY with MAX
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[0 1000]",
        "LOAD", "1", "price",
        "SORTBY", "2", "@price", "DESC", "MAX", "5"
    )
    assert result[0] == 5
    assert result[1][1] == b'1000'
    assert result[2][1] == b'999'
    assert result[3][1] == b'998'
    assert result[4][1] == b'997'
    assert result[5][1] == b'996'

    # 4. APPLY with arithmetic expression
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[100 100]",
        "LOAD", "1", "price",
        "APPLY", "@price * 2", "AS", "double_price"
    )
    assert result[0] == 1
    assert result[1][1] == b'100'
    assert result[1][3] == b'200'

    # 5. FILTER stage
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "1", "price",
        "FILTER", "@price > 998"
    )
    assert result[0] == 2
    assert {result[1][1], result[2][1]} == {b'999', b'1000'}

    # 6. GROUPBY with COUNT reducer
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "1", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "COUNT", "0", "AS", "count"
    )
    assert result[0] == 2  # electronics and books
    rows = {result[i][1]: result[i][3] for i in range(1, len(result))}
    assert rows[b'electronics'] == b'500'
    assert rows[b'books'] == b'500'

    # 7. GROUPBY with SUM reducer
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 10]",
        "LOAD", "2", "price", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "SUM", "1", "@price", "AS", "total_price"
    )
    assert result[0] == 2
    rows = {result[i][1]: result[i][3] for i in range(1, len(result))}
    # electronics: 1+3+5+7+9 = 25, books: 2+4+6+8+10 = 30
    assert rows[b'electronics'] == b'25'
    assert rows[b'books'] == b'30'

    # 8. GROUPBY with AVG reducer
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 4]",
        "LOAD", "2", "price", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "AVG", "1", "@price", "AS", "avg_price"
    )
    assert result[0] == 2
    rows = {result[i][1]: result[i][3] for i in range(1, len(result))}
    # electronics: avg(1,3) = 2, books: avg(2,4) = 3
    assert rows[b'electronics'] == b'2'
    assert rows[b'books'] == b'3'

    # 9. GROUPBY with MIN and MAX reducers
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "2", "price", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "MIN", "1", "@price", "AS", "min_price",
        "REDUCE", "MAX", "1", "@price", "AS", "max_price"
    )
    assert result[0] == 2
    for i in range(1, len(result)):
        row = dict(zip(result[i][::2], result[i][1::2]))
        if row[b'category'] == b'electronics':
            assert row[b'min_price'] == b'1'
            assert row[b'max_price'] == b'999'
        else:
            assert row[b'min_price'] == b'2'
            assert row[b'max_price'] == b'1000'

    # 10. GROUPBY with COUNT_DISTINCT reducer
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "3", "price", "rating", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "COUNT_DISTINCT", "1", "@rating", "AS", "distinct_ratings"
    )
    assert result[0] == 2
    for i in range(1, len(result)):
        row = dict(zip(result[i][::2], result[i][1::2]))
        assert row[b'distinct_ratings'] == b'50'

    # 10b. COUNT_DISTINCT without AS
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "3", "price", "rating", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "COUNT_DISTINCT", "1", "@rating"
    )
    assert result[0] == 2
    for i in range(1, len(result)):
        row = dict(zip(result[i][::2], result[i][1::2]))
        assert row[b'COUNT_DISTINCT(@rating)'] == b'50'

    # 11. GROUPBY with STDDEV reducer
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 4]",
        "LOAD", "2", "price", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "STDDEV", "1", "@price", "AS", "price_stddev"
    )
    assert result[0] == 2

    # 12. GROUPBY + SORTBY + LIMIT pipeline
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "2", "price", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "SUM", "1", "@price", "AS", "total",
        "SORTBY", "2", "@total", "DESC",
        "LIMIT", "0", "1"
    )
    assert result[0] == 1

    # 13. APPLY + FILTER pipeline
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "2", "price", "rating",
        "APPLY", "@price * @rating", "AS", "score",
        "FILTER", "@score > 90000"
    )
    assert result[0] > 0
    for i in range(1, len(result)):
        row = dict(zip(result[i][::2], result[i][1::2]))
        assert float(row[b'score']) > 90000

    # 14. APPLY + SORTBY + LIMIT pipeline
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "1", "price",
        "APPLY", "@price + 100", "AS", "adjusted",
        "SORTBY", "2", "@adjusted", "ASC",
        "LIMIT", "0", "3"
    )
    assert result[0] == 3
    assert result[1][3] == b'101'
    assert result[2][3] == b'102'
    assert result[3][3] == b'103'

    # 15. FILTER + SORTBY + LIMIT pipeline
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "1", "price",
        "FILTER", "@price >= 990",
        "SORTBY", "2", "@price", "ASC",
        "LIMIT", "0", "5"
    )
    assert result[0] == 5
    assert result[1][1] == b'990'
    assert result[-1][1] == b'994'

    # 16. multiple LIMIT stages
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[0 1000]",
        "LOAD", "1", "price",
        "SORTBY", "2", "@price", "ASC", "MAX", "500",
        "LIMIT", "400", "10",
        "FILTER", "@price >= 406",
        "LIMIT", "0", "5",
        "APPLY", "@price * 10", "AS", "scaled",
        "LIMIT", "0", "1"
    )
    # [1, [b'price', b'406', b'scaled', b'4060']]
    assert result[0] == 1
    assert result[1][1] == b'406'
    assert result[1][3] == b'4060'

    # 17. FIRST_VALUE reducer - simple mode (no BY clause)
    # Note: Simple mode is non-deterministic as it depends on retrieval order
    # We only verify that valid values are returned, not specific values
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "2", "price", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "FIRST_VALUE", "1", "@price", "AS", "first_price"
    )
    assert result[0] == 2
    for i in range(1, len(result)):
        row = dict(zip(result[i][::2], result[i][1::2]))
        assert b'category' in row
        assert b'first_price' in row
        first_price = float(row[b'first_price'])
        # Verify it's a valid price from the dataset (1-1000)
        assert 1.0 <= first_price <= 1000.0
        # Verify category matches expected values
        if row[b'category'] == b'electronics':
            # Electronics has odd prices (1, 3, 5, ..., 999)
            assert int(first_price) % 2 == 1
        else:
            # Books has even prices (2, 4, 6, ..., 1000)
            assert int(first_price) % 2 == 0

    # 18. FIRST_VALUE reducer - sorted ASC mode (with BY clause)
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "3", "price", "rating", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "FIRST_VALUE", "4", "@price", "BY", "@rating", "ASC", "AS", "price_with_min_rating"
    )
    assert result[0] == 2
    for i in range(1, len(result)):
        row = dict(zip(result[i][::2], result[i][1::2]))
        assert b'category' in row
        assert b'price_with_min_rating' in row
        price_with_min_rating = float(row[b'price_with_min_rating'])
        if row[b'category'] == b'electronics':
            # Multiple electronics have the same minimum rating (1.0), so any of their prices is valid
            valid_prices_for_min_rating = {1, 101, 201, 301, 401, 501, 601, 701, 801, 901}
            assert price_with_min_rating in valid_prices_for_min_rating, \
                f"Electronics price_with_min_rating should be one of {valid_prices_for_min_rating}, got {price_with_min_rating}"
        else:
            # Multiple books have the same minimum rating (2.0), so any of their prices is valid
            valid_prices_for_min_rating = {2, 102, 202, 302, 402, 502, 602, 702, 802, 902}
            assert price_with_min_rating in valid_prices_for_min_rating, \
                f"Books price_with_min_rating should be one of {valid_prices_for_min_rating}, got {price_with_min_rating}"

    # 19. FIRST_VALUE reducer - sorted DESC mode (with BY clause)
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "3", "price", "rating", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "FIRST_VALUE", "4", "@price", "BY", "@rating", "DESC", "AS", "price_with_max_rating"
    )
    assert result[0] == 2
    for i in range(1, len(result)):
        row = dict(zip(result[i][::2], result[i][1::2]))
        assert b'category' in row
        assert b'price_with_max_rating' in row
        price_with_max_rating = float(row[b'price_with_max_rating'])
        if row[b'category'] == b'electronics':
            # Multiple electronics have the same maximum rating (99.0), so any of their prices is valid
            valid_prices_for_max_rating = {99, 199, 299, 399, 499, 599, 699, 799, 899, 999}
            assert price_with_max_rating in valid_prices_for_max_rating, \
                f"Electronics price_with_max_rating should be one of {valid_prices_for_max_rating}, got {price_with_max_rating}"
        else:
            # Multiple books have the same maximum rating (100.0), so any of their prices is valid
            valid_prices_for_max_rating = {100, 200, 300, 400, 500, 600, 700, 800, 900, 1000}
            assert price_with_max_rating in valid_prices_for_max_rating, \
                f"Books price_with_max_rating should be one of {valid_prices_for_max_rating}, got {price_with_max_rating}"

    # 20. FIRST_VALUE reducer - multiple groups with independent results
    # Note: Simple mode (first_price) is non-deterministic
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "3", "price", "rating", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "FIRST_VALUE", "1", "@price", "AS", "first_price",
        "REDUCE", "FIRST_VALUE", "4", "@price", "BY", "@rating", "ASC", "AS", "price_min_rating",
        "REDUCE", "FIRST_VALUE", "4", "@price", "BY", "@rating", "DESC", "AS", "price_max_rating",
        "REDUCE", "COUNT", "0", "AS", "count"
    )
    assert result[0] == 2
    
    electronics_found = False
    books_found = False
    
    for i in range(1, len(result)):
        row = dict(zip(result[i][::2], result[i][1::2]))
        assert b'category' in row
        assert b'first_price' in row
        assert b'price_min_rating' in row
        assert b'price_max_rating' in row
        assert b'count' in row
        
        category = row[b'category']
        first_price = float(row[b'first_price'])
        price_min_rating = float(row[b'price_min_rating'])
        price_max_rating = float(row[b'price_max_rating'])
        count = int(row[b'count'])
        
        if category == b'electronics':
            electronics_found = True
            # Simple mode is non-deterministic, just verify valid range
            assert 1.0 <= first_price <= 1000.0, f"Electronics first_price out of range: {first_price}"
            assert int(first_price) % 2 == 1, f"Electronics should have odd prices, got {first_price}"
            # Sorted modes - multiple electronics have the same min/max rating, so any of their prices is valid
            valid_prices_for_min_rating = {1, 101, 201, 301, 401, 501, 601, 701, 801, 901}
            assert price_min_rating in valid_prices_for_min_rating, \
                f"Electronics price_min_rating should be one of {valid_prices_for_min_rating}, got {price_min_rating}"
            valid_prices_for_max_rating = {99, 199, 299, 399, 499, 599, 699, 799, 899, 999}
            assert price_max_rating in valid_prices_for_max_rating, \
                f"Electronics price_max_rating should be one of {valid_prices_for_max_rating}, got {price_max_rating}"
            assert count == 500, f"Electronics count should be 500, got {count}"
        elif category == b'books':
            books_found = True
            # Simple mode is non-deterministic, just verify valid range
            assert 1.0 <= first_price <= 1000.0, f"Books first_price out of range: {first_price}"
            assert int(first_price) % 2 == 0, f"Books should have even prices, got {first_price}"
            # Sorted modes - multiple books have the same min/max rating, so any of their prices is valid
            valid_prices_for_min_rating = {2, 102, 202, 302, 402, 502, 602, 702, 802, 902}
            assert price_min_rating in valid_prices_for_min_rating, \
                f"Books price_min_rating should be one of {valid_prices_for_min_rating}, got {price_min_rating}"
            valid_prices_for_max_rating = {100, 200, 300, 400, 500, 600, 700, 800, 900, 1000}
            assert price_max_rating in valid_prices_for_max_rating, \
                f"Books price_max_rating should be one of {valid_prices_for_max_rating}, got {price_max_rating}"
            assert count == 500, f"Books count should be 500, got {count}"
        else:
            raise AssertionError(f"Unexpected category: {category}")
    
    assert electronics_found, "Electronics group not found in results"
    assert books_found, "Books group not found in results"

    # 21. FIRST_VALUE reducer - numeric field type handling
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "2", "price", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "FIRST_VALUE", "4", "@price", "BY", "@price", "ASC", "AS", "min_price"
    )
    assert result[0] == 2
    for i in range(1, len(result)):
        row = dict(zip(result[i][::2], result[i][1::2]))
        min_price = float(row[b'min_price'])
        if row[b'category'] == b'electronics':
            assert min_price == 1.0, f"Electronics min_price should be 1.0, got {min_price}"
        else:
            assert min_price == 2.0, f"Books min_price should be 2.0, got {min_price}"

    # 22. QUANTILE reducer - median (0.5)
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 100]",
        "LOAD", "1", "price",
        "GROUPBY", "0",
        "REDUCE", "QUANTILE", "2", "@price", "0.5", "AS", "median_price"
    )
    assert result[0] == 1
    median = float(result[1][1])
    assert 49.5 <= median <= 51.5, f"Expected median near 50.5, got {median}"

    # 23. QUANTILE reducer - 99th percentile (0.99)
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 100]",
        "LOAD", "1", "price",
        "GROUPBY", "0",
        "REDUCE", "QUANTILE", "2", "@price", "0.99", "AS", "p99"
    )
    assert result[0] == 1
    p99 = float(result[1][1])
    assert 98.0 <= p99 <= 100.0, f"Expected p99 near 99, got {p99}"

    # 24. Multiple QUANTILE reducers in same query
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 100]",
        "LOAD", "1", "price",
        "GROUPBY", "0",
        "REDUCE", "QUANTILE", "2", "@price", "0.5", "AS", "median",
        "REDUCE", "QUANTILE", "2", "@price", "0.99", "AS", "p99",
        "REDUCE", "QUANTILE", "2", "@price", "0.25", "AS", "q1"
    )
    assert result[0] == 1
    row = dict(zip(result[1][::2], result[1][1::2]))
    median = float(row[b'median'])
    p99 = float(row[b'p99'])
    q1 = float(row[b'q1'])
    assert 49.5 <= median <= 51.5, f"Expected median near 50.5, got {median}"
    assert 98.0 <= p99 <= 100.0, f"Expected p99 near 99, got {p99}"
    assert 24.0 <= q1 <= 27.0, f"Expected q1 near 25.75, got {q1}"

    # 25. QUANTILE with GROUPBY operations
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 100]",
        "LOAD", "2", "price", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "QUANTILE", "2", "@price", "0.5", "AS", "median_price"
    )
    assert result[0] == 2
    for i in range(1, len(result)):
        row = dict(zip(result[i][::2], result[i][1::2]))
        median_price = float(row[b'median_price'])
        # electronics: odd prices 1..99 (n=50); books: even prices 2..100 (n=50).
        if row[b'category'] == b'electronics':
            assert 48.0 <= median_price <= 52.0, f"Expected electronics median near 50, got {median_price}"
        else:
            assert 49.0 <= median_price <= 53.0, f"Expected books median near 51, got {median_price}"

    # 26. QUANTILE with numeric fields (rating)
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@rating:[1 100]",
        "LOAD", "1", "rating",
        "GROUPBY", "0",
        "REDUCE", "QUANTILE", "2", "@rating", "0.5", "AS", "median_rating"
    )
    assert result[0] == 1
    median_rating = float(result[1][1])
    # rating = (i % 100) + 1.0 for i in 0..999 (n=1000), uniform over 1..100.
    assert 48.5 <= median_rating <= 52.5, f"Expected rating median near 50.5, got {median_rating}"

def validate_quantile_cluster_queries(client: Valkey):
    """
        Test FT.AGGREGATE QUANTILE reducer against a sharded dataset.
    """
    # Median over the full price range (1..1000), fanned out across shards.
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "1", "price",
        "GROUPBY", "0",
        "REDUCE", "QUANTILE", "2", "@price", "0.5", "AS", "median_price"
    )
    assert result[0] == 1
    median = float(result[1][1])
    assert 490.0 <= median <= 510.0, f"Expected median near 500, got {median}"

def validate_aggregate_count_distinctish(client: Valkey):
    """
        Test FT.AGGREGATE with COUNT_DISTINCTISH reducer.
        Uses the 1000-record dataset: price 1-1000 (unique), rating cycles
        through (i%100)+1.0 so each category gets 50 distinct ratings,
        category alternates electronics/books (500 each).
        The estimates are deterministic for a given hash input.
    """
    expected_prices = {b'electronics': 501, b'books': 501}
    # 1. Basic COUNT_DISTINCTISH - count distinct prices per category
    # 500 unique prices per category
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "2", "price", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "COUNT_DISTINCTISH", "1", "@price", "AS", "approx_distinct"
    )
    assert result[0] == 2
    for i in range(1, len(result)):
        row = dict(zip(result[i][::2], result[i][1::2]))
        approx = float(row[b'approx_distinct'])
        assert approx == expected_prices[row[b'category']], f"{row[b'category']}: got {approx}"

    # 2. Multiple COUNT_DISTINCTISH reducers in same query
    result = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "3", "price", "rating", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "COUNT_DISTINCTISH", "1", "@price", "AS", "approx_prices",
        "REDUCE", "COUNT_DISTINCTISH", "1", "@rating", "AS", "approx_ratings"
    )
    assert result[0] == 2
    for i in range(1, len(result)):
        row = dict(zip(result[i][::2], result[i][1::2]))
        approx_prices = float(row[b'approx_prices'])
        approx_ratings = float(row[b'approx_ratings'])
        assert approx_prices == expected_prices[row[b'category']], f"{row[b'category']}: got {approx_prices}"
        assert approx_ratings == 50, f"Expected 50, got {approx_ratings}"

    # 3. COUNT_DISTINCTISH vs COUNT_DISTINCT comparison
    result_exact = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "2", "rating", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "COUNT_DISTINCT", "1", "@rating", "AS", "exact"
    )
    result_approx = client.execute_command(
        "FT.AGGREGATE", "products", "@price:[1 1000]",
        "LOAD", "2", "rating", "category",
        "GROUPBY", "1", "@category",
        "REDUCE", "COUNT_DISTINCTISH", "1", "@rating", "AS", "approx"
    )
    assert result_exact[0] == 2
    assert result_approx[0] == 2
    exact_by_category = {}
    for i in range(1, len(result_exact)):
        row_exact = dict(zip(result_exact[i][::2], result_exact[i][1::2]))
        exact_by_category[row_exact[b'category']] = float(row_exact[b'exact'])
    for i in range(1, len(result_approx)):
        row_approx = dict(zip(result_approx[i][::2], result_approx[i][1::2]))
        category = row_approx[b'category']
        exact_val = exact_by_category[category]
        approx_val = float(row_approx[b'approx'])
        # No register collisions: equals COUNT_DISTINCT
        assert approx_val == exact_val, f"{category}: exact={exact_val}, approx={approx_val}"



class TestNonVector(ValkeySearchTestCaseBase):

    def test_basic(self):
        """
            Test a numeric query and tag + numeric query on Hash/JSON docs in Valkey Search CMD.
        """
        # Create indexes:
        client: Valkey = self.server.get_new_client()
        create_indexes(client)
        # Data population:
        for doc in hash_docs:
            assert client.execute_command(*doc) == 5
        for doc in json_docs:
            assert client.execute_command(*doc) == b"OK"
        # Validation of numeric and tag queries.
        validate_non_vector_queries(client)
        # Test LIMIT functionality
        validate_limit_queries(client)
        # Test bare wildcard functionality
        validate_bare_wildcard_queries(client)
        # Test AGGREGATE functionality
        validate_aggregate_queries(client)

    def test_aggregate_complex(self):
        client: Valkey = self.server.get_new_client()
        create_indexes(client)
        for doc in aggregate_complex_hash_docs:
            assert client.execute_command(*doc) == 3
        for doc in json_docs:
            assert client.execute_command(*doc) == b"OK"
        validate_aggregate_complex_queries(client)
        # Test RANDOM_SAMPLE functionality
        validate_random_sample_queries(client, aggregate_complex_hash_docs)
        validate_random_sample_error_queries(client)
        validate_aggregate_count_distinctish(client)

    def test_aggregate_count_distinctish(self):
        client: Valkey = self.server.get_new_client()
        create_indexes(client)
        for doc in aggregate_complex_hash_docs:
            assert client.execute_command(*doc) == 3
        validate_aggregate_count_distinctish(client)

    def test_aggregate_params_odd_count_rejected(self):
        """An odd PARAMS count is rejected before any value is read, as
        FT.SEARCH rejects it."""
        client: Valkey = self.server.get_new_client()
        create_indexes(client)
        for doc in hash_docs:
            assert client.execute_command(*doc) == 5
        query = ("FT.AGGREGATE", "products", "@price:[1 1000]", "LOAD", "1", "price")
        result = client.execute_command(
            *query, "PARAMS", "4", "lo", "1", "hi", "1000", "LIMIT", "0", "1")
        assert len(result) == 2
        for params in (["1", "lo"],
                       ["3", "lo", "1", "hi", "1000"],
                       ["3", "lo", "1", "hi", "LIMIT", "0", "10"]):
            with pytest.raises(ResponseError,
                               match=r"Parameter count must be an even number"):
                client.execute_command(*query, "PARAMS", *params)

    def test_uningested_multi_field(self):
        """
            Test out the case where some index fields are not ingested. But other numeric and tag fields are.
        """
        client: Valkey = self.server.get_new_client()
        # Create multi-field index with TEXT, NUMERIC, and TAG fields
        multi_field_index = "FT.CREATE multifield_products ON HASH PREFIX 1 multifield_product: SCHEMA price NUMERIC rating NUMERIC new_field1 NUMERIC category TAG new_field2 TAG"
        assert client.execute_command(multi_field_index) == b"OK"
        # Data population with multifield_ prefix
        for doc in hash_docs:
            assert client.execute_command(*["HSET", "multifield_" + doc[1]] + doc[2:]) == 5
        # Test numeric query
        result = client.execute_command("FT.SEARCH", "multifield_products", "@price:[300 1000] @rating:[4.4 +inf]")
        assert result[0] == 1
        assert result[1] == b'multifield_product:1'
        # Test tag + numeric query
        result = client.execute_command("FT.SEARCH", "multifield_products", "@category:{books} @price:[10 30] @rating:[4.7 +inf]")
        assert result[0] == 1
        assert result[1] == b'multifield_product:4'

    def test_zero_length_json_key_is_indexed(self):
        client: Valkey = self.server.get_new_client()

        assert client.execute_command(
            "JSON.SET", "", "$",
            json.dumps({"category": "books", "price": 19.99, "rating": 4.8})
        ) == b"OK"
        assert client.execute_command(
            "FT.CREATE", "idx", "ON", "JSON", "PREFIX", "1", "",
            "SCHEMA",
            "$.category", "AS", "category", "TAG",
            "$.price", "AS", "price", "NUMERIC",
            "$.rating", "AS", "rating", "NUMERIC"
        ) == b"OK"

        IndexingTestHelper.wait_for_backfill_complete_on_node(client, "idx")

        result = client.execute_command(
            "FT.SEARCH", "idx", "@category:{books} @price:[19 20]"
        )
        assert result[0] == 1
        assert result[1] == b""
        assert result[2][0] == b"$"
        assert json.loads(result[2][1].decode("utf-8")) == {
            "category": "books",
            "price": 19.99,
            "rating": 4.8,
        }

        assert client.execute_command(
            "JSON.SET", "", "$",
            json.dumps({"category": "books", "price": 25.0, "rating": 4.8})
        ) == b"OK"
        waiters.wait_for_true(
            lambda: client.execute_command(
                "FT.SEARCH", "idx", "@category:{books} @price:[25 25]", "NOCONTENT"
            )[0] == 1
        )
        waiters.wait_for_true(
            lambda: client.execute_command(
                "FT.SEARCH", "idx", "@category:{books} @price:[19 20]", "NOCONTENT"
            )[0] == 0
        )

    def test_numeric_sortby(self):
        client: Valkey = self.server.get_new_client()
        create_numeric_sortby_data(client, client)
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "sortby_idx")
        validate_numeric_sortby_queries(client)

    def test_numeric_sortby_refills_dropped_candidates(self):
        client: Valkey = self.server.get_new_client()
        validate_numeric_sortby_refills_dropped_candidates([client], client)

    def test_numeric_sortby_refills_dropped_candidates_in_multi(self):
        client: Valkey = self.server.get_new_client()
        validate_numeric_sortby_refills_dropped_candidates(
            [client], client, multi=True)

    def test_json_match_all_sortby(self):
        """A bare `*` on a JSON index has no filter, so the fetch is returned
        without revalidation. The sortby field must still be found under its
        alias, not its `$.price` path, or the reply is left unsorted."""
        client: Valkey = self.server.get_new_client()
        assert client.execute_command(
            "FT.CREATE", "idx", "ON", "JSON", "PREFIX", "1", "doc:",
            "SCHEMA", "$.price", "AS", "price", "NUMERIC"
        ) == b"OK"
        for i, price in enumerate([30, 10, 40, 20]):
            assert client.execute_command(
                "JSON.SET", f"doc:{i}", "$", json.dumps({"price": price})
            ) == b"OK"
        IndexingTestHelper.wait_for_backfill_complete_on_node(client, "idx")

        result = client.execute_command(
            "FT.SEARCH", "idx", "*", "SORTBY", "price", "ASC", "WITHSORTKEYS"
        )
        assert result[0] == 4
        # Each row is key, sort key, fields.
        rows = [result[i:i + 3] for i in range(1, len(result), 3)]
        assert [row[0] for row in rows] == [b"doc:1", b"doc:3", b"doc:0", b"doc:2"]
        assert [row[1] for row in rows] == [b"#10", b"#20", b"#30", b"#40"]

    def test_json_root_field_sortby(self):
        """A field defined on the root path `$` is both the whole record and
        the sortby field, so the fetched root is read twice."""
        client: Valkey = self.server.get_new_client()
        assert client.execute_command(
            "FT.CREATE", "idx", "ON", "JSON", "PREFIX", "1", "k:",
            "SCHEMA", "$", "AS", "doc", "TAG"
        ) == b"OK"
        assert client.execute_command("JSON.SET", "k:1", "$", '"red"') == b"OK"
        IndexingTestHelper.wait_for_backfill_complete_on_node(client, "idx")

        result = client.execute_command("FT.SEARCH", "idx", "*", "SORTBY", "doc")
        assert result[0] == 1
        assert result[1] == b"k:1"
        assert b"$" in result[2]

    def test_bulk_limit_background_changes(self):
        """
            Test bulk operations with various LIMIT and OFFSET combinations to validate background limit changes.
        """
        client: Valkey = self.server.get_new_client()
        create_bulk_data_standalone(client)
        validate_bulk_limit_queries(client)

    def test_tag_and_negate_at_scale(self):
        """
            Test TAG and negated TAG queries with bulk data to exercise the tag index at scale.
        """
        client: Valkey = self.server.get_new_client()
        create_bulk_data_standalone(client)
        validate_tag_and_negate_queries(client)

    def test_tag_case_only_update_keeps_membership(self):
        """
            A case-only update on a case-insensitive TAG field must keep the key searchable.
        """
        client: Valkey = self.server.get_new_client()
        client.execute_command(
            "FT.CREATE", "idx", "ON", "HASH", "PREFIX", "1", "k:",
            "SCHEMA", "color", "TAG")
        for old, new in [("Red", "red"), ("red", "RED"), ("Red,red", "RED")]:
            client.execute_command("HSET", "k:1", "color", old)
            client.execute_command("HSET", "k:1", "color", new)
            IndexingTestHelper.wait_for_indexing_complete_on_node(client, "idx")
            result = client.execute_command(
                "FT.SEARCH", "idx", "@color:{red}", "NOCONTENT")
            assert result == [1, b"k:1"], f"{old} -> {new}: {result}"

class TestSortKeyPrefixGate(ValkeySearchTestCaseDebugMode):
    """
        The WITHSORTKEYS sort-key prefix ('#' for NUMERIC, '$' otherwise;
        issue #1353 item 4) is gated on search.emulate-release: pre-1.3.0
        every sort key used '#'. debug-mode is required to set
        emulate-release at the module version.
    """

    def test_sortkey_prefix_gate(self):
        client: Valkey = self.server.get_new_client()
        assert client.execute_command(
            "FT.CREATE", "skg_idx", "ON", "HASH", "PREFIX", "1", "skg:",
            "SCHEMA", "m", "TAG", "z", "TEXT", "SORTABLE",
            "n", "NUMERIC") == b"OK"
        assert client.execute_command(
            "HSET", "skg:1", "m", "all", "z", "apple", "n", "1") == 3
        # NUMERIC stays '#' on both sides of the gate.
        for release, z_prefix in (("1.2.1", b"#"), ("1.3.0", b"$")):
            assert client.execute_command(
                "CONFIG", "SET", "search.emulate-release", release) == b"OK"
            result = client.execute_command(
                "FT.SEARCH", "skg_idx", "@m:{all}", "SORTBY", "z", "ASC",
                "WITHSORTKEYS", "RETURN", "1", "z", "DIALECT", "2")
            assert result == [1, b"skg:1", z_prefix + b"apple",
                              [b"z", b"apple"]], f"emulate-release {release}"
            result = client.execute_command(
                "FT.SEARCH", "skg_idx", "@m:{all}", "SORTBY", "n", "ASC",
                "WITHSORTKEYS", "RETURN", "1", "n", "DIALECT", "2")
            assert result == [1, b"skg:1", b"#1",
                              [b"n", b"1"]], f"emulate-release {release}"


class TestReturnClauseGate(ValkeySearchTestCaseDebugMode):
    """
        Repeated RETURN clauses are last-one-wins (issue #1353 item 7),
        gated on search.emulate-release: pre-1.3.0 a `RETURN 0` latched
        no-content for the whole command and repeated clauses accumulated
        fields. The NOCONTENT keyword is sticky on both sides of the gate.
        debug-mode is required to set emulate-release at the module version.
    """

    def test_divergence_return_clause_gate(self):
        client: Valkey = self.server.get_new_client()
        assert client.execute_command(
            "FT.CREATE", "rcg_idx", "ON", "HASH", "PREFIX", "1", "rcg:",
            "SCHEMA", "m", "TAG", "p", "NUMERIC", "title", "TEXT") == b"OK"
        assert client.execute_command(
            "HSET", "rcg:1", "m", "all", "p", "10",
            "title", "hello world") == 3
        # TODO: remove the valkey-side indexing barriers like this one.
        # valkey-search blocks the writing client until its own mutation is
        # indexed, so a single-connection write-then-search cannot observe a
        # stale index; the barrier is kept only for test-suite convention.
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "rcg_idx")

        with_title = [1, b"rcg:1", [b"title", b"hello world"]]
        id_only = [1, b"rcg:1"]
        for release, later_return, replaced, latched in (
            # Legacy: RETURN 0 latches no-content; field lists accumulate.
            ("1.2.1", id_only,
             [1, b"rcg:1", [b"title", b"hello world", b"p", b"10"]],
             id_only),
            # Fixed: the last RETURN clause wins.
            ("1.3.0", with_title, [1, b"rcg:1", [b"p", b"10"]], id_only),
        ):
            assert client.execute_command(
                "CONFIG", "SET", "search.emulate-release", release) == b"OK"
            result = client.execute_command(
                "FT.SEARCH", "rcg_idx", "@m:{all}", "RETURN", "0",
                "RETURN", "1", "title", "DIALECT", "2")
            assert result == later_return, f"emulate-release {release}"
            result = client.execute_command(
                "FT.SEARCH", "rcg_idx", "@m:{all}", "RETURN", "1", "title",
                "RETURN", "1", "p", "DIALECT", "2")
            assert result == replaced, f"emulate-release {release}"
            # A final RETURN 0 suppresses fields on both sides of the gate.
            result = client.execute_command(
                "FT.SEARCH", "rcg_idx", "@m:{all}", "RETURN", "1", "title",
                "RETURN", "0", "DIALECT", "2")
            assert result == latched, f"emulate-release {release}"
            # NOCONTENT stays sticky on both sides of the gate.
            result = client.execute_command(
                "FT.SEARCH", "rcg_idx", "@m:{all}", "NOCONTENT",
                "RETURN", "1", "title", "DIALECT", "2")
            assert result == id_only, f"emulate-release {release}"


class TestSortByAlias(ValkeySearchTestCaseDebugMode):
    """
        Issue #1440. The fix is ungated, so each release must give one order;
        debug-mode lets the tests set emulate-release.
    """

    def test_sortby_alias_collision(self):
        # Alias b is c's field; sba:2 lacks field b, so its c stays empty.
        client: Valkey = self.server.get_new_client()
        assert client.execute_command(
            "FT.CREATE", "sba_idx", "ON", "HASH", "PREFIX", "1", "sba:",
            "SCHEMA", "a", "AS", "b", "NUMERIC", "b", "AS", "c", "NUMERIC",
            "v", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2",
            "DISTANCE_METRIC", "L2") == b"OK"
        vec = struct.pack("<2f", 0.0, 0.0)
        assert client.execute_command(
            "HSET", "sba:1", "a", 7, "b", 500, "v", vec) == 3
        assert client.execute_command("HSET", "sba:2", "a", 5, "v", vec) == 2
        assert client.execute_command(
            "HSET", "sba:3", "a", 6, "b", 100, "v", vec) == 3
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "sba_idx")
        knn = ["*=>[KNN 3 @v $q]", "PARAMS", "2", "q", vec]
        with_c = [3, b"sba:2", b"#5", [],
                  b"sba:3", b"#6", [b"c", b"100"],
                  b"sba:1", b"#7", [b"c", b"500"]]
        for release in ("1.2.1", "1.3.0"):
            assert client.execute_command(
                "CONFIG", "SET", "search.emulate-release", release) == b"OK"
            for query in (["@b:[0 10]"], ["*"], knn):
                result = client.execute_command(
                    "FT.SEARCH", "sba_idx", *query, "SORTBY", "b", "ASC",
                    "WITHSORTKEYS", "RETURN", "1", "c", "DIALECT", "2")
                assert result == with_c, (release, query, result)
            result = client.execute_command(
                "FT.SEARCH", "sba_idx", "@b:[0 10]", "SORTBY", "b", "DESC",
                "NOCONTENT", "DIALECT", "2")
            assert result == [3, b"sba:1", b"sba:3", b"sba:2"], release

    def test_sortkey_gates_count_once_per_reply_with_cursor(self):
        # Each reply, first or FT.CURSOR READ, counts each gate once.
        client: Valkey = self.server.get_new_client()
        assert client.execute_command(
            "FT.CREATE", "sbw_idx", "ON", "HASH", "PREFIX", "1", "sbw:",
            "SCHEMA", "a", "AS", "b", "NUMERIC", "b", "AS", "c",
            "NUMERIC") == b"OK"
        for key, a, b in (("sbw:1", 7, 500), ("sbw:2", 5, 900),
                          ("sbw:3", 6, 100)):
            assert client.execute_command("HSET", key, "a", a, "b", b) == 2
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "sbw_idx")
        counters = ("ft_search_sortkey_type_prefix", "ft_search_sortkey_nil")

        def uses():
            usage = compatibility_usage(client)
            return [usage.get(c, 0) for c in counters]

        for release, per_reply in (("1.2.1", 1), ("1.3.0", 0)):
            assert client.execute_command(
                "CONFIG", "SET", "search.emulate-release", release) == b"OK"
            before = uses()
            total, rows, cursor = client.execute_command(
                "FT.SEARCH", "sbw_idx", "@b:[0 10]", "SORTBY", "b", "ASC",
                "WITHSORTKEYS", "RETURN", "1", "c", "WITHCURSOR", "COUNT", "2",
                "DIALECT", "2")
            assert total == 3 and len(rows) == 2 and cursor != 0
            assert [n - b for n, b in zip(uses(), before)] == [per_reply] * 2
            before = uses()
            batch, cursor = client.execute_command(
                "FT.CURSOR", "READ", "sbw_idx", cursor)
            assert batch[0] == 1 and cursor == 0
            assert [n - b for n, b in zip(uses(), before)] == [per_reply] * 2

    def test_sortby_knn_prefill(self):
        # KNN with RETURN sorts rows the index can fill and rows it cannot.
        client: Valkey = self.server.get_new_client()
        assert client.execute_command(
            "FT.CREATE", "sbk_h", "ON", "HASH", "PREFIX", "1", "sbkh:",
            "SCHEMA", "t", "TEXT", "n", "NUMERIC", "a", "AS", "s", "NUMERIC",
            "v", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2",
            "DISTANCE_METRIC", "L2") == b"OK"
        assert client.execute_command(
            "FT.CREATE", "sbk_j", "ON", "JSON", "PREFIX", "1", "sbkj:",
            "SCHEMA", "$.t", "AS", "t", "TEXT", "$.n", "AS", "n", "NUMERIC",
            "$.a", "AS", "s", "NUMERIC", "$.v", "AS", "v", "VECTOR", "FLAT",
            "6", "TYPE", "FLOAT32", "DIM", "2", "DISTANCE_METRIC",
            "L2") == b"OK"
        vec = struct.pack("<2f", 0.0, 0.0)
        docs = (("1", "charlie", "0.1234567890123456", 7, 1.0),
                ("2", "alpha", "0.2234567890123456", 5, 2.0),
                ("3", "bravo", "0.3234567890123456", 6, 3.0),
                ("4", "delta", "0.4234567890123456", None, 4.0))
        for i, t, n, a, x in docs:
            fields = {"t": t, "n": n, "v": struct.pack("<2f", x, 0.0)}
            doc = {"t": t, "n": float(n), "v": [x, 0.0]}
            if a is not None:
                fields["a"] = a
                doc["a"] = a
            client.hset(f"sbkh:{i}", mapping=fields)
            assert client.execute_command(
                "JSON.SET", f"sbkj:{i}", "$", json.dumps(doc)) == b"OK"
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "sbk_h")
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "sbk_j")
        knn = ["*=>[KNN 4 @v $q]", "PARAMS", "2", "q", vec]
        indexed = {"1": b"0.123456789012", "2": b"0.223456789012",
                   "3": b"0.323456789012", "4": b"0.423456789012"}
        stored = {i: n.encode() for i, _, n, _, _ in docs}
        # The index holds no TEXT, so a TEXT sort reads each row from the key
        # and its RETURN numbers are the stored bytes.
        for release, absent, text in (("1.2.1", b"#", b"#"),
                                      ("1.3.0", None, b"$")):
            assert client.execute_command(
                "CONFIG", "SET", "search.emulate-release", release) == b"OK"
            for idx, prefix in (("sbk_h", "sbkh:"), ("sbk_j", "sbkj:")):
                for field, rows in (
                        ("s", [("2", b"#5", indexed), ("3", b"#6", indexed),
                               ("1", b"#7", indexed), ("4", absent, indexed)]),
                        ("t", [("2", text + b"alpha", stored),
                               ("3", text + b"bravo", stored),
                               ("1", text + b"charlie", stored),
                               ("4", text + b"delta", stored)])):
                    result = client.execute_command(
                        "FT.SEARCH", idx, *knn, "SORTBY", field, "ASC",
                        "WITHSORTKEYS", "RETURN", "1", "n", "DIALECT", "2")
                    expected = [4]
                    for i, sort_key, n_of in rows:
                        expected += [(prefix + i).encode(), sort_key,
                                     [b"n", n_of[i]]]
                    assert result == expected, (release, idx, field, result)

    def test_sortby_knn_field_indexed_twice(self):
        # Field a is x and z NUMERIC and y TAG; y sorts as text, not as x's
        # number.
        client: Valkey = self.server.get_new_client()
        assert client.execute_command(
            "FT.CREATE", "sbt_idx", "ON", "HASH", "PREFIX", "1", "sbt:",
            "SCHEMA", "a", "AS", "x", "NUMERIC", "a", "AS", "y", "TAG",
            "a", "AS", "z", "NUMERIC", "v", "VECTOR", "FLAT", "6", "TYPE",
            "FLOAT32", "DIM", "2", "DISTANCE_METRIC", "L2") == b"OK"
        for i, a in ((1, ".6"), (2, "0.5"), (3, "+0.55")):
            assert client.execute_command(
                "HSET", f"sbt:{i}", "a", a, "v",
                struct.pack("<2f", float(i), 0.0)) == 2
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "sbt_idx")
        knn = ["*=>[KNN 3 @v $q]", "PARAMS", "2", "q",
               struct.pack("<2f", 0.0, 0.0)]
        for release, prefix in (("1.2.1", b"#"), ("1.3.0", b"$")):
            assert client.execute_command(
                "CONFIG", "SET", "search.emulate-release", release) == b"OK"
            for query in (["*"], knn):
                result = client.execute_command(
                    "FT.SEARCH", "sbt_idx", *query, "SORTBY", "y", "ASC",
                    "WITHSORTKEYS", "RETURN", "1", "x", "DIALECT", "2")
                expected = [3]
                for i, a in ((3, b"+0.55"), (1, b".6"), (2, b"0.5")):
                    expected += [f"sbt:{i}".encode(), prefix + a, [b"x", a]]
                assert result == expected, (release, query, result)
            # A NUMERIC on the same field: the index's text is z's own.
            result = client.execute_command(
                "FT.SEARCH", "sbt_idx", *knn, "SORTBY", "z", "ASC", "RETURN",
                "1", "x", "DIALECT", "2")
            assert result == [3, b"sbt:2", [b"x", b"0.5"],
                              b"sbt:3", [b"x", b"0.55"],
                              b"sbt:1", [b"x", b"0.6"]], (release, result)

    def test_sortby_alias_stray_field(self):
        # An undeclared field named like the alias is not the attribute.
        client: Valkey = self.server.get_new_client()
        assert client.execute_command(
            "FT.CREATE", "sbf_idx", "ON", "HASH", "PREFIX", "1", "sbf:",
            "SCHEMA", "price_v2", "AS", "price", "NUMERIC",
            "n", "NUMERIC") == b"OK"
        assert client.execute_command(
            "HSET", "sbf:new1", "price_v2", 700, "n", 1) == 2
        assert client.execute_command(
            "HSET", "sbf:new2", "price_v2", 500, "n", 1) == 2
        assert client.execute_command(
            "HSET", "sbf:old1", "price", 300, "n", 1) == 2
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "sbf_idx")
        for release, query in ((r, q) for r in ("1.2.1", "1.3.0")
                               for q in (["*"], ["@n:[0 10]"])):
            assert client.execute_command(
                "CONFIG", "SET", "search.emulate-release", release) == b"OK"
            for order, present in (("ASC", [b"sbf:new2", b"sbf:new1"]),
                                   ("DESC", [b"sbf:new1", b"sbf:new2"])):
                keys = present + [b"sbf:old1"]
                sort_keys = [b"#" + str(
                    {b"sbf:new1": 700, b"sbf:new2": 500}[k]).encode()
                             for k in present] + [
                                 b"#" if release == "1.2.1" else None]
                base = ["FT.SEARCH", "sbf_idx", *query, "SORTBY", "price",
                        order, "WITHSORTKEYS"]
                result = client.execute_command(*base, "DIALECT", "2")
                assert result[0] == 3, result
                assert result[1::3] == keys, (release, query, order, result)
                assert result[2::3] == sort_keys, (release, query, order, result)
                assert [b"price", b"300"] == [
                    x for x in result[3::3][2] if x in (b"price", b"300")]
                result = client.execute_command(
                    *base, "RETURN", "1", "price_v2", "DIALECT", "2")
                assert result[1::3] == keys, (release, query, order, result)
                assert result[2::3] == sort_keys, (release, query, order, result)

    def test_sortby_alias_matrix(self):
        # Values chosen so neither key order nor KNN order is the sorted order.
        client: Valkey = self.server.get_new_client()
        vec = struct.pack("<2f", 0.0, 0.0)
        values = {1: 7, 2: 5, 3: 6}  # key suffix -> a; sorted asc: 2, 3, 1
        assert client.execute_command(
            "FT.CREATE", "sbm_h", "ON", "HASH", "PREFIX", "1", "sbmh:",
            "SCHEMA", "a", "AS", "s", "NUMERIC", "t", "TEXT",
            "v", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2",
            "DISTANCE_METRIC", "L2") == b"OK"
        assert client.execute_command(
            "FT.CREATE", "sbm_j", "ON", "JSON", "PREFIX", "1", "sbmj:",
            "SCHEMA", "$.a", "AS", "s", "NUMERIC", "$.t", "AS", "t", "TEXT",
            "$.v", "AS", "v", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32",
            "DIM", "2", "DISTANCE_METRIC", "L2") == b"OK"
        for i, a in values.items():
            assert client.execute_command(
                "HSET", f"sbmh:{i}", "a", a, "t", "word", "v",
                struct.pack("<2f", float(i), 0.0)) == 3
            assert client.execute_command(
                "JSON.SET", f"sbmj:{i}", "$",
                json.dumps({"a": a, "t": "word", "v": [float(i), 0.0]})) == b"OK"
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "sbm_h")
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "sbm_j")

        def ids(result):
            return [x for x in result[1:] if isinstance(x, bytes)
                    and x[:4] in (b"sbmh", b"sbmj")]

        knn = ["*=>[KNN 3 @v $q]", "PARAMS", "2", "q", vec]
        for release in ("1.2.1", "1.3.0"):
            assert client.execute_command(
                "CONFIG", "SET", "search.emulate-release", release) == b"OK"
            for idx, prefix in (("sbm_h", b"sbmh:"), ("sbm_j", b"sbmj:")):
                asc = [prefix + b"2", prefix + b"3", prefix + b"1"]
                desc = list(reversed(asc))
                for query in (["@s:[0 10]"], ["*"], knn):
                    for order, expected in (("ASC", asc), ("DESC", desc)):
                        base = ["FT.SEARCH", idx, *query, "SORTBY", "s", order]
                        tail = ["DIALECT", "2"]
                        where = (release, idx, query, order)
                        for shape in ([], ["NOCONTENT"], ["RETURN", "1", "t"],
                                      ["RETURN", "1", "s"]):
                            result = client.execute_command(
                                *base, *shape, *tail)
                            assert ids(result) == expected, (where, shape,
                                                             result)
                        result = client.execute_command(
                            *base, "WITHSORTKEYS", "RETURN", "1", "t", *tail)
                        assert result[0] == 3, result
                        assert result[1::3] == expected, (where, result)
                        want = [b"#" + str(values[int(k[-1:])]).encode()
                                for k in expected]
                        assert result[2::3] == want, (where, result)


class TestSortByResponseLimits(ValkeySearchTestCaseBase):
    def test_internal_sortby_entries_do_not_count(self):
        client: Valkey = self.server.get_new_client()
        assert client.execute_command(
            "FT.CREATE", "srl_idx", "ON", "HASH", "PREFIX", "1", "srl:",
            "SCHEMA", "price_v2", "AS", "price", "NUMERIC", "title", "TAG",
            "note", "TAG") == b"OK"
        title = "x" * 95
        for key, price in (("srl:1", 700), ("srl:2", 500), ("srl:3", 900)):
            assert client.execute_command(
                "HSET", key, "price_v2", price, "title", title, "note",
                "n") == 3
        IndexingTestHelper.wait_for_indexing_complete_on_node(client, "srl_idx")

        # One row's RETURN footprint: 2 fields, 5 + 95 + 4 + 1 = 105 bytes.
        fields_config = "search.max-search-result-fields-count"
        size_config = "search.max-search-result-record-size"
        saved = {c: client.config_get(c)[c] for c in (fields_config, size_config)}
        row = [b"title", title.encode(), b"note", b"n"]
        sorted_rows = [3, b"srl:2", b"#500", row, b"srl:1", b"#700", row,
                       b"srl:3", b"#900", row]
        try:
            for fields, size, expected in ((2, 10 * 1024 * 1024, sorted_rows),
                                           (10, 105, sorted_rows),
                                           (1, 10 * 1024 * 1024, [0]),
                                           (10, 104, [0])):
                assert client.config_set(fields_config, fields)
                assert client.config_set(size_config, size)
                result = client.execute_command(
                    "FT.SEARCH", "srl_idx", "@price:[0 1000]", "SORTBY",
                    "price", "ASC", "WITHSORTKEYS", "RETURN", "2", "title",
                    "note", "DIALECT", "2")
                assert result == expected, (fields, size, result)
        finally:
            for config, value in saved.items():
                client.config_set(config, value)


class TestAggregateReducerAlias(ValkeySearchTestCaseDebugMode):
    """
        A REDUCE with no AS clause auto-generates its output name, and which form
        it generates is gated on search.emulate-release (see COMPATIBILITY.md).
        debug-mode is required to set emulate-release above the module version.
    """

    def test_default_reducer_alias(self):
        client: Valkey = self.server.get_new_client()
        create_indexes(client)
        for doc in hash_docs:
            assert client.execute_command(*doc) == 5
        for release, alias in (("1.2.1", b'COUNT_DISTINCT(@rating)'),
                               ("1.3.0", b'__generated_aliascount_distinctrating')):
            assert client.execute_command("CONFIG", "SET", "search.emulate-release", release) == b"OK"
            result = client.execute_command(
                "FT.AGGREGATE", "products", "@price:[1 1000]",
                "LOAD", "2", "rating", "category",
                "GROUPBY", "1", "@category",
                "REDUCE", "COUNT_DISTINCT", "1", "@rating"
            )
            assert result[0] >= 1
            for i in range(1, len(result)):
                row = dict(zip(result[i][::2], result[i][1::2]))
                assert alias in row, f"{release}: expected {alias} in {list(row)}"

class TestNonVectorCluster(ValkeySearchClusterTestCase):

    def test_non_vector_cluster(self):
        """
            Test a numeric query and tag + numeric query on Hash/JSON docs in Valkey Search CME.
        """
        # Create indexes:
        cluster_client: ValkeyCluster = self.new_cluster_client()
        client: Valkey = self.new_client_for_primary(0)
        create_indexes(client)
        # Data population:
        for doc in hash_docs:
            assert cluster_client.execute_command(*doc) == 5
        for doc in json_docs:
            assert cluster_client.execute_command(*doc) == b"OK"
        create_bulk_data_cluster(client, cluster_client)
        time.sleep(1)
        # Validation of numeric and tag queries.
        validate_non_vector_queries(client)
        # Test LIMIT functionality
        validate_limit_queries(client)
        # Test bulk limit functionality
        validate_bulk_limit_queries(client)

    def test_numeric_sortby_cluster(self):
        """
            Each shard trims its numeric SORTBY candidates in the background;
            the coordinator's merged page must still match a full sort.
        """
        cluster_client: ValkeyCluster = self.new_cluster_client()
        client: Valkey = self.new_client_for_primary(0)
        create_numeric_sortby_data(client, cluster_client)
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            [self.new_client_for_primary(i) for i in range(self.CLUSTER_SIZE)],
            "sortby_idx")
        validate_numeric_sortby_queries(client)

    def test_numeric_sortby_refills_dropped_candidates_cluster(self):
        validate_numeric_sortby_refills_dropped_candidates(
            [self.new_client_for_primary(i) for i in range(self.CLUSTER_SIZE)],
            self.new_cluster_client())

    def test_bare_wildcard_cluster(self):
        """
            Test bare '*' match-all FT.SEARCH in Valkey Search CME. The
            match-all flag is derived on the coordinating node and has to reach
            each shard, which never re-parses the query string.
        """
        cluster_client: ValkeyCluster = self.new_cluster_client()
        client: Valkey = self.new_client_for_primary(0)
        create_indexes(client)
        for doc in hash_docs:
            assert cluster_client.execute_command(*doc) == 5
        time.sleep(1)
        validate_bare_wildcard_queries(client)

    def test_aggregate_complex_cluster(self):
        cluster_client: ValkeyCluster = self.new_cluster_client()
        client: Valkey = self.new_client_for_primary(0)
        create_indexes(client)
        for doc in aggregate_complex_hash_docs:
            assert cluster_client.execute_command(*doc) == 3
        for doc in aggregate_complex_json_docs:
            assert cluster_client.execute_command(*doc) == b"OK"
        validate_aggregate_complex_queries(cluster_client)
        # Test RANDOM_SAMPLE functionality in cluster mode
        validate_random_sample_queries(cluster_client, aggregate_complex_hash_docs)
        validate_random_sample_error_queries(cluster_client)
        # Test QUANTILE functionality in cluster mode
        validate_quantile_cluster_queries(cluster_client)
        validate_aggregate_count_distinctish(cluster_client)
    
    def test_max_search_keys_fetch_limited(self):
        """
        Test max-nonvector-search-results-fetched with non-vector fields.
        Tests both prefilter path (numeric/tag queries) and optimized path (text queries).
        """        
        cluster_client: ValkeyCluster = self.new_cluster_client()
        client: Valkey = self.new_client_for_primary(0)

        
        # Set config on all cluster nodes 
        for i in range(self.CLUSTER_SIZE):
            node_client = self.new_client_for_primary(i)
            assert node_client.execute_command("CONFIG SET search.max-nonvector-search-results-fetched 5") == b"OK"
    
        # Create index with numeric, tag, AND text fields
        index_cmd = "FT.CREATE idx ON HASH PREFIX 1 doc: SCHEMA price NUMERIC category TAG description TEXT"
        assert client.execute_command(index_cmd) == b"OK"
        # Insert 100 documents with all field types
        for i in range(100):
            price = 10 + i
            category = "cat" + str(i % 5)
            description = f"product laptop model{i}"
            cluster_client.execute_command("HSET", f"doc:{i}", "price", str(price), "category", category, "description", description)
        
        # Query with limit 100 but should be restricted by the config
        # Uses tag+numeric AND to route through EvaluatePrefilteredKeys (prefilter path)
        # In cluster mode with 3 nodes: each node fetch-limits to 5, total ~15 returned
        result = client.execute_command("FT.SEARCH", "idx", "@category:{cat0} @price:[0 +inf]", "LIMIT", "0", "100")
        
        # Verify fetch-limited in cluster mode:
        #  In cluster: 3 nodes × 5 limit = ~15 results (may vary by hash distribution)
        assert 10 <= result[0] <= 20, f"Expected ~15 after limiting the fetch count, got {result[0]}"
        actual_results = (len(result) - 1) // 2
        assert actual_results == result[0]
        
        # Test with NOCONTENT
        result_nocontent = client.execute_command("FT.SEARCH", "idx", "@price:[0 +inf]", "LIMIT", "0", "100", "NOCONTENT")
        assert 10 <= result_nocontent[0] <= 20, f"Expected ~15 after limiting the fetch count, got {result_nocontent[0]}"
        actual_keys = len(result_nocontent) - 1
        assert actual_keys == result_nocontent[0]
        
        # Test user's LIMIT with fetch-limited
        # Truncated to ~15, then LIMIT 0 5 returns first 5 of those
        result_limit = client.execute_command("FT.SEARCH", "idx", "@category:{cat0} @price:[0 +inf]", "LIMIT", "0", "5")
        assert 10 <= result_limit[0] <= 20, f"Expected ~15 after limiting the fetch count, got {result_limit[0]}"
        actual_limited = (len(result_limit) - 1) // 2
        assert actual_limited == 5, f"Expected 5 results after user LIMIT, got {actual_limited}"
        
        # Test LIMIT with offset: LIMIT 5 10 (skip first 5, return next 10)
        result_offset = client.execute_command("FT.SEARCH", "idx", "@price:[0 +inf]", "LIMIT", "5", "10")
        assert 10 <= result_offset[0] <= 20, f"Expected ~15 after limiting the fetch count, got {result_offset[0]}"
        actual_offset = (len(result_offset) - 1) // 2
        # Should get ~10 results (15 total - 5 skipped = 10 remaining, capped by user's 10)
        assert 5 <= actual_offset <= 12, f"Expected ~10 results with LIMIT 5 10, got {actual_offset}"
        
        # Test LIMIT with offset exceeding available: LIMIT 5 20 (skip 5, request 20)
        result_exceed = client.execute_command("FT.SEARCH", "idx", "@price:[0 +inf]", "LIMIT", "5", "20")
        assert 10 <= result_exceed[0] <= 20, f"Expected ~15 after limiting the fetch count, got {result_exceed[0]}"
        actual_exceed = (len(result_exceed) - 1) // 2
        # Should still get ~10 results (all remaining after offset 5)
        assert 5 <= actual_exceed <= 12, f"Expected ~10 results with LIMIT 5 20, got {actual_exceed}"
        
        # TEXT QUERY TESTS
        result_text = client.execute_command("FT.SEARCH", "idx", "@description:laptop", "LIMIT", "0", "100")
        assert 10 <= result_text[0] <= 20, f"Expected ~15 after limiting the fetch count for text query, got {result_text[0]}"
        actual_text = (len(result_text) - 1) // 2
        assert actual_text == result_text[0], f"Text query: Actual count should match result count"
        
        # Test text query with NOCONTENT
        result_text_nocontent = client.execute_command("FT.SEARCH", "idx", "@description:laptop", "LIMIT", "0", "100", "NOCONTENT")
        assert 10 <= result_text_nocontent[0] <= 20, f"Expected ~15 after limiting the fetch count for text NOCONTENT, got {result_text_nocontent[0]}"
        actual_text_keys = len(result_text_nocontent) - 1
        assert actual_text_keys == result_text_nocontent[0], f"Text NOCONTENT: key count should match fetch-limited count"
        
        # Test text query with user LIMIT
        result_text_limit = client.execute_command("FT.SEARCH", "idx", "@description:laptop", "LIMIT", "0", "5")
        assert 10 <= result_text_limit[0] <= 20, f"Expected ~15 after limiting the fetch count for text LIMIT, got {result_text_limit[0]}"
        actual_text_limited = (len(result_text_limit) - 1) // 2
        assert actual_text_limited == 5, f"Expected 5 results after user LIMIT on text query, got {actual_text_limited}"

        # Verify fetch-limited queries metric
        client.execute_command("CONFIG SET search.info-developer-visible yes")
        assert client.info("search").get("search_nonvector_results_fetched_limited_count", 0) == 8


class TestSortByAliasCluster(ValkeySearchClusterTestCaseDebugMode):
    """
        Issue #1440 on rows merged from other shards.
    """

    def test_sortby_alias_cluster(self):
        cluster_client: ValkeyCluster = self.new_cluster_client()
        coordinator: Valkey = self.new_client_for_primary(0)
        assert coordinator.execute_command(
            "FT.CREATE", "sbc_idx", "ON", "HASH", "PREFIX", "1", "sbc:",
            "SCHEMA", "a", "AS", "b", "NUMERIC", "b", "AS", "c", "NUMERIC",
            "v", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "2",
            "DISTANCE_METRIC", "L2") == b"OK"
        # b = 1000 - 10 * a, so sorting by hash field b gives the reverse order.
        a_values = {1: 7, 2: 5, 3: 6, 4: 9, 5: 1, 6: 8, 7: 3, 8: 2, 9: 4}
        for i, a in a_values.items():
            assert cluster_client.execute_command(
                "HSET", f"sbc:{i}", "a", a, "b", 1000 - 10 * a, "v",
                struct.pack("<2f", float(i), 0.0)) == 3
        IndexingTestHelper.wait_for_indexing_complete_on_all_nodes(
            self.get_all_primary_clients(), "sbc_idx")
        # Some rows must have crossed the wire.
        slots = {cluster_client.execute_command("CLUSTER", "KEYSLOT",
                                                f"sbc:{i}") for i in a_values}
        assert len(slots) > 1

        by_a = [f"sbc:{i}".encode()
                for i in sorted(a_values, key=lambda i: a_values[i])]
        knn = ["*=>[KNN 9 @v $q]", "PARAMS", "2", "q",
               struct.pack("<2f", 0.0, 0.0)]

        def ids(result):
            return [x for x in result[1:]
                    if isinstance(x, bytes) and x.startswith(b"sbc:")]

        for release in ("1.2.1", "1.3.0"):
            for node in self.get_all_primary_clients():
                assert node.execute_command(
                    "CONFIG", "SET", "search.emulate-release",
                    release) == b"OK"
            for query in (["@b:[0 10]"], ["*"], knn):
                for order, expected in (("ASC", by_a),
                                        ("DESC", list(reversed(by_a)))):
                    base = ["FT.SEARCH", "sbc_idx", *query, "SORTBY", "b",
                            order]
                    for shape in ([], ["NOCONTENT"], ["RETURN", "1", "c"]):
                        result = coordinator.execute_command(
                            *base, *shape, "DIALECT", "2")
                        assert ids(result) == expected, (release, query,
                                                         order, shape, result)
            result = coordinator.execute_command(
                "FT.SEARCH", "sbc_idx", "@b:[0 10]", "SORTBY", "b", "ASC",
                "WITHSORTKEYS", "RETURN", "1", "c", "DIALECT", "2")
            assert result[0] == 9, result
            assert result[1::3] == by_a, (release, result)
            want = [b"#" + str(a_values[int(k[-1:])]).encode() for k in by_a]
            assert result[2::3] == want, (release, result)
