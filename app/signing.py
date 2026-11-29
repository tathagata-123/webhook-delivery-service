"""Versioned HMAC over the exact stored bytes, using Python's standard library."""
import hashlib
import hmac


def signed_headers(secret, timestamp, endpoint_id, delivery_id, raw):
    prefix = f'v1.{timestamp}.{endpoint_id}.{delivery_id}.'.encode('ascii')
    signature = hmac.new(secret, prefix + raw, hashlib.sha256).hexdigest()
    return {'Content-Type': 'application/json', 'Webhook-Version': 'v1',
            'Webhook-Timestamp': str(timestamp), 'Webhook-Endpoint-ID': str(endpoint_id),
            'Webhook-Delivery-ID': str(delivery_id), 'Webhook-Signature': signature}
