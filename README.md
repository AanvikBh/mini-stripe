# gRPC based Stripe 

This is a miniature version of Stripe, which is a payment gateway that interfaces with various
bank servers to manage transactions.

##  System Components
### Bank Servers
- Represents an individual bank.
- Multiple bank servers will be instantiated, each with a unique name.
### Clients
- Interacts with the payment gateway.
- Clients must register with the gateway and provide bank account details.
- Support for multiple clients there.
### Payment Gateway
- The central entity that interfaces between clients and bank servers.
- Handles transactions between clients and banks.


## Secure Authentication, Authorization, and Logging 
### Authentication
A secure and robust payment service requires strict authentication and authorization mechanisms to ensure
only authorized users can access the system and perform transactions. In a Stripe-like service, clients must
authenticate before initiating payments. The system will employ SSL/TLS mutual authentication
for communication security and role-based authorization to restrict access to sensitive
operations.
- Clients must authenticate themselves with the Stripe service before making transactions.
- Clients provide their username and password, which are validated against stored credentials (Some users are loaded at the server side before hand and these will serve as existing users in the system.)
- A setup file with dummy data is there for simulation purposes. The bank
servers would need to read from that file and load the information relevant only to that bank. 
- Communication between the client and server is secured using SSL/TLS to prevent eavesdropping, which is done using certificates.
- gRPC Configuration: The gateway server will configure SSL/TLS credentials using its own server
certificate and private key. Similarly, the client will verify the server’s certificate using the trusted
Certificate Authority (CA).

### Authorization
Authorization ensures that only authenticated users with the correct permissions can access certain resources.
For example, a client can:
- View their balance.
- Initiate transactions (only within available funds).

### Logging
Logging is essential for monitoring the health of the system and troubleshooting potential issues. In
companies, the logs are used for recovery as well but for the scope of this assignment we are just focussing
on capturing logs and will not be utilizing them for any task. gRPC interceptors provide an ideal
mechanism to log every request, response, and error, which is important for both debugging and other
tasks as well. \ 

`Verbose Logging with gRPC Interceptors`: To capture detailed logs for each gRPC request, there is a logging interceptor. This interceptor will log the incoming requests, the server’s
response, the status of the response, and any errors that occur. This logging mechanism will provide
full transparency into the payment flow, helping to track down any issues in real-time. \
\
`Logging Information`: The logs include the following information:
- The transaction amount.
- Client identification information (e.g., client ID, IP address).
- Method name (for e.g., ProcessPayment).
- Any errors or exceptions, including error codes and messages.
- Transaction Integrity and Retry Logging: In case of network failures or timeouts during payment
processing, retries may be attempted. The interceptor will also log when a transaction is retried,
ensuring that the payment gateway correctly handles idempotency.


## Idempotent Payments 
When you’re designing some systems, changes are inherently idempotent e.g. updating user information
repeatedly yields the same result (think of any PUT request). 
It has been made sure that if the same transaction gets retried (perhaps the earlier one failed to
return in the specified timeout and the server resent the transaction), the application of these changes is
idempotent. So if the transaction is of Rs. 100, the system shouldn’t accidentally deduct Rs. 200 from the
sender’s account. \

To summarize, the requirements are: \
- Ensure payments are idempotent—retrying a transaction should not cause multiple deductions.
- Simple timestamp-based deduplication is not allowed.
- Implement a scalable approach.

## Offline Payments 
Say the client initiates a payment, but the payment gateway is down (or you’re offline) and you’re unable
to send the request i.e. it fails.
To handle such situations, the client must maintain a queue of payments when it’s offline and (re)send
the pending ones when the connection comes back up. 

Requirements
- Clients must queue payments when they are offline.
- Pending payments should be automatically resent once connectivity is restored.
- Only handles cases where the client is offline, not the payment gateway.
- Notify clients about the success/failure of processed payments-offline or otherwise.

## 2PC with Timeout 
Payments are implemented using 2 phase commit transactions. The voters
are going to be the sending and receiving bank servers and the coordinator is the payment gateway. 
Note that transactions must be aborted after a certain timeout and
shouldn’t go through on any end if any of the participants ultimately aborts.

## Idempotency Approach: 
Storing idempotency keys (uuid4) to response, expiration mapping in gateway cache. When a retry message gets sent to it, it first checks whether the idempotency key is in cache. If it is, but no response is stored in it so far, then it returns that the transaction is being processed. If it is not, then gateway returns the response message first time, and also that the payment is already done. \
Proof of correctness for this is publically available in the resources given. 

## Offline Payments:
When the client decides to go offline, it turns off a bool which prevents sending any messages to gateway. All the requests are then sent to a local queue of that client. The feature of this queue is that it cannot store retry requests, by the nature of idempotency of the offline payments. 

## Configuration:

### Gateway:
`python3 payment_gateway.py 50051 ./config_files/bank_config.json`

### Bank Server:
`python3 bank_server.py <Bank Name> <Bank Port>`

### Client:
`python3 client.py <username>`