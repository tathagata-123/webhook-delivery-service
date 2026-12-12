"""Versioned HMAC over the request path, identity headers and stored bytes."""
import hmac


def signed_headers(secret, timestamp, path, endpoint_id, delivery_id, raw):
    timestamp, endpoint, delivery = str(timestamp), str(endpoint_id), str(delivery_id)
    prefix = f'v1.{timestamp}.{path}.{endpoint}.{delivery}.'.encode('ascii')
    return {'Content-Type': 'application/json', 'Webhook-Version': 'v1',
            'Webhook-Timestamp': timestamp, 'Webhook-Endpoint-ID': endpoint,
            'Webhook-Delivery-ID': delivery,
            'Webhook-Signature': hmac.digest(secret, prefix + raw, 'sha256').hex()}
