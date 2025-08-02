import utils
import payment_pb2
import payment_pb2_grpc
import grpc
import json
import os
from concurrent import futures
import time
import logging
import threading

logging.basicConfig(level=logging.INFO)

accounts_lock = threading.Lock()

# Load SSL/TLS certificates
with open("./ssl-tls/server.key", "rb") as f:
    private_key = f.read()
with open("./ssl-tls/server.crt", "rb") as f:
    certificate = f.read()
with open("./ssl-tls/ca.crt", "rb") as f:
    ca_certificate = f.read()

class LoggingInterceptor(grpc.ServerInterceptor):
    def intercept_service(self, continuation, handler_call_details):
        logging.info(f"Received request: {handler_call_details.method}")
        handler = continuation(handler_call_details)

        if handler is None:
            return None

        # If unary-unary method exists, wrap it safely
        if hasattr(handler, 'unary_unary'):
            original_unary_unary = handler.unary_unary

            class WrappedUnaryUnary:
                def __call__(self, request, context):
                    logging.info(f"Processing: {handler_call_details.method}")
                    result = original_unary_unary(request, context)
                    logging.info(f"Completed: {handler_call_details.method}")
                    return result

            return grpc.unary_unary_rpc_method_handler(
                WrappedUnaryUnary(),
                request_deserializer=handler.request_deserializer,
                response_serializer=handler.response_serializer
            )

        return handler

class BankServiceServicer(payment_pb2_grpc.BankServiceServicer):
    def __init__(self, bank_name):
        self.bank_name = bank_name
        self.accounts = {}  # account_id -> balance
        self.payment_gateway_stub = self.connect_to_payment_gateway()

        logging.info(f"Bank server {bank_name} initialized")

        # Define bank-specific client data file
        self.client_data_file = f'./config_files/{bank_name}_clients.json'
        self.accounts_data_file = f'./config_files/{bank_name}_accounts.json'

        # Load clients specific to this bank
        self.clients = self.load_clients()
        print(self.clients)
        self.client_info_lock = threading.Lock()

        # Initialize with some test accounts
        self.accounts = self.load_accounts()
        print(self.accounts)

        # Notify Payment Gateway about connection
        self.notify_gateway_connection(status=True)

    def connect_to_payment_gateway(self):
        channel = grpc.insecure_channel('localhost:50051')
        logging.info("Connected to Payment Gateway on port 50051")
        return payment_pb2_grpc.PaymentGatewayStub(channel)

    def load_clients(self):
        if os.path.exists(self.client_data_file):
            with open(self.client_data_file, 'r') as f:
                return json.load(f)
        return {}
    
    def load_accounts(self):
        if os.path.exists(self.accounts_data_file):
            with open(self.accounts_data_file, 'r') as f:
                return json.load(f)
        return {}

    def save_accounts(self):
        with open(self.accounts_data_file, 'w') as f:
            json.dump(self.accounts, f, indent=4)

    def notify_gateway_connection(self, status):
        try:
            self.payment_gateway_stub.NotifyBankStatus(
                payment_pb2.BankStatusRequest(
                    bank_name=self.bank_name,
                    status=status
                )
            )
            logging.info(f"Sent connection status to Payment Gateway: {status}")
        except Exception as e:
            logging.error(f"Failed to notify Payment Gateway: {e}")


    def CheckBalance(self, request, context):
        logging.info(f"Bank {self.bank_name} received balance check for account {request.account_id}")

        account = next((acc for acc in self.accounts if acc['account_id'] == request.account_id), None)
        if not account:
            return payment_pb2.BalanceResponse(
                balance=0.0,
                success=False,
                message=f"Account {request.account_id} not found"
            )
        # logging.info(f"Balance: {account['balance']}")
        return payment_pb2.BalanceResponse(
            balance=account['balance'],
            success=True,
            message="Balance retrieved successfully"
        )
    
    def Authenticate(self, request, context):
        logging.info(f"Authentication request for username: {request.username}")

        with self.client_info_lock:    
            for client_info in self.clients:
                if client_info['username'] == request.username and client_info['password'] == request.password:
                    new_session_token = utils.generate_session_token()
                    return payment_pb2.AuthResponse(
                        success=True,
                        message="Authentication successful",
                        session_tokens={self.bank_name:new_session_token}
                    )

        return payment_pb2.AuthResponse(
            success=False,
            message="Invalid username or password",
            session_tokens={}
        )

    def ProcessWithdraw(self, request, context):
        logging.info(f"Withdrawal request for account: {request.from_account}")

        with self.client_info_lock:
            client_info = next((client for client in self.clients if client['username'] == request.username and client['password'] == request.password), None)
            if not client_info:
                return payment_pb2.TransactionResponse(
                    success=False,
                    message="Authentication failed"
                )

        with accounts_lock:
            from_account = next((acc for acc in self.accounts if acc['account_id'] == request.from_account), None)
            if not from_account:
                return payment_pb2.TransactionResponse(
                    success=False,
                    message=f"Account {request.from_account} not found"
                )

            if from_account['balance'] < request.amount:
                return payment_pb2.TransactionResponse(
                    success=False,
                    message="Insufficient funds"
                )

            from_account['balance'] -= request.amount
            self.save_accounts()

        logging.info(f"Withdrawal completed successfully: {request.transaction_id}")

        response = payment_pb2.TransactionResponse(
            success=True,
            message="Withdrawal processed successfully"
        )
        return response

    def ProcessDeposit(self, request, context):
        logging.info(f"Deposit request for account: {request.to_account}")

        with self.client_info_lock:
            client_info = next((client for client in self.clients if client['username'] == request.username and client['password'] == request.password), None)
            if not client_info:
                return payment_pb2.TransactionResponse(
                    success=False,
                    message="Authentication failed"
                )

        with accounts_lock:
            to_account = next((acc for acc in self.accounts if acc['account_id'] == request.to_account), None)
            if not to_account:
                return payment_pb2.TransactionResponse(
                    success=False,
                    message=f"Account {request.to_account} not found"
                )
            
            to_account['balance'] += request.amount
            self.save_accounts()
            logging.info(f"Transaction completed successfully: {request.transaction_id}")

        response = payment_pb2.TransactionResponse(
            success=True,
            message="Transaction processed successfully"
        )
        return response


    def TwoPhaseCommit(self, request, context):
        """Handle 2PC Prepare phase from Payment Gateway."""
        logging.info(f"Received 2PC request for {request.transaction_id} at {self.bank_name}")
        account = None
        less_funds = False
        with accounts_lock:
            account = next((acc for acc in self.accounts if acc['account_id'] == request.account), None)
            if request.transaction_type == "withdraw":
                if account['balance'] < request.amount:
                    less_funds = True

        if not account or less_funds:
            return payment_pb2.TwoPhaseResponse(confirmation=False)

        return payment_pb2.TwoPhaseResponse(confirmation=True)
    
    def RollbackTransaction(self, request, context):
        logging.info(f"Rollback request received for account {request.account_id} with amount {request.amount}")

        with accounts_lock:
            # Find the account
            account = next((acc for acc in self.accounts if acc['account_id'] == request.account_id), None)
            
            if not account:
                return payment_pb2.TransactionResponse(
                    success=False,
                    message=f"Account {request.account_id} not found"
                )

            # Reverse the withdrawal by adding the amount back
            account['balance'] += request.amount
            self.save_accounts()
            logging.info(f"Rollback successful. New balance for {request.account_id}: {account['balance']}")

            return payment_pb2.TransactionResponse(
                success=True,
                message="Transaction rollback successful"
            )


def serve(bank_name, port):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10), interceptors=[LoggingInterceptor()])
    # server = grpc.server(
    #     futures.ThreadPoolExecutor(max_workers=10), 
    #     interceptors=[LoggingInterceptor(), AuthInterceptor(), IdempotencyInterceptor()]
    # )
    bank_servicer = BankServiceServicer(bank_name)
    payment_pb2_grpc.add_BankServiceServicer_to_server(bank_servicer, server)
    server.add_insecure_port(f'[::]:{port}')
    server.start()
    logging.info(f"Bank server {bank_name} started on port {port}")

    try:
        while True:
            time.sleep(86400)  # Sleep for a day
    except KeyboardInterrupt:
        # Notify Payment Gateway about disconnection
        bank_servicer.notify_gateway_connection(status=False)
        server.stop(0)

if __name__ == '__main__':
    import sys
    if len(sys.argv) != 3:
        print("Usage: python bank_server.py <bank_name> <port>")
        sys.exit(1)

    bank_name = sys.argv[1]
    port = int(sys.argv[2])
    serve(bank_name, port)
