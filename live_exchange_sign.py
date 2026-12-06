"""Bitunix REST signing helpers shared by read and private write clients."""
import hashlib
import json


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def query_string(params):
    params = dict(params or {})
    return "".join(k + str(params[k]) for k in sorted(params))


def body_string(body):
    if body is None:
        return ""
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False)


def sign(key, secret, *, query_params=None, body=None, nonce, timestamp):
    """Return the request sign header value for GET (body empty) or POST."""
    q = query_string(query_params)
    b = body_string(body) if body is not None else ""
    return digest(digest(f"{nonce}{timestamp}{key}{q}{b}") + secret)


def auth_headers(key, secret, *, query_params=None, body=None, nonce, timestamp):
    return {
        "api-key": key,
        "nonce": nonce,
        "timestamp": timestamp,
        "sign": sign(key, secret, query_params=query_params, body=body, nonce=nonce, timestamp=timestamp),
        "Content-Type": "application/json",
    }


def signed_post_body(body):
    """Canonical POST JSON string; must match the bytes sent and the signature input."""
    return body_string(body)