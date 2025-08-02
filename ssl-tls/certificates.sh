# Generate a private key for the CA
openssl genpkey -algorithm RSA -out ca.key

# Generate a self-signed CA certificate
openssl req -x509 -new -nodes -key ca.key -sha256 -days 365 -out ca.crt \
    -subj "/C=US/ST=State/L=City/O=MyOrg/CN=MyCA"

# Generate a private key for the server
openssl genpkey -algorithm RSA -out server.key

# Create a Certificate Signing Request (CSR) for the server
openssl req -new -key server.key -out server.csr \
    -subj "/C=US/ST=State/L=City/O=MyOrg/CN=localhost"

# Sign the server certificate with the CA
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -out server.crt -days 365 -sha256

# Generate a private key for the client
openssl genpkey -algorithm RSA -out client.key

# Create a Certificate Signing Request (CSR) for the client
openssl req -new -key client.key -out client.csr \
    -subj "/C=US/ST=State/L=City/O=MyOrg/CN=client"

# Sign the client certificate with the CA
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -out client.crt -days 365 -sha256

