
# Now let's implement our system components
# First, the common utilities file (utils.py)
import uuid
import time
import hashlib
import secrets

def generate_api_key():
    return str(uuid.uuid4())

def generate_transaction_id():
    return str(uuid.uuid4())

def get_timestamp():
    return time.strftime("%Y-%m-%d %H:%M:%S")

def hash_password(password):
    """Hash a password for storing."""
    salt = secrets.token_hex(16)
    pwdhash = hashlib.pbkdf2_hmac('sha256', password.encode('utf-8'), 
                                   salt.encode('utf-8'), 100000)
    return salt + ':' + pwdhash.hex()

def verify_password(stored_password, provided_password):
    """Verify a stored password against one provided by user"""
    salt, stored_hash = stored_password.split(':')
    pwdhash = hashlib.pbkdf2_hmac('sha256', 
                                   provided_password.encode('utf-8'), 
                                   salt.encode('utf-8'), 
                                   100000)
    return pwdhash.hex() == stored_hash

def generate_session_token():
    """Generate a secure session token"""
    return secrets.token_urlsafe(32)

def generate_idempotency_key():
    """Generate a unique idempotency key"""
    return secrets.token_urlsafe(16)

# print(hash_password("abcd"))