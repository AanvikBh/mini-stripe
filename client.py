import utils
import payment_pb2
import payment_pb2_grpc
import grpc
import logging
import time
import threading
from grpc import UnaryUnaryClientInterceptor
from queue import Queue
from datetime import datetime

logging.basicConfig(level=logging.INFO)

GATEWAY_HOST = 'localhost'
GATEWAY_PORT = 50051
# RECONNECTION_CHECK_PERIOD = 10  # seconds

# Load CA certificate for verification
with open("./ssl-tls/ca.crt", "rb") as f:
    ca_certificate = f.read()

class LoggingInterceptor(UnaryUnaryClientInterceptor):
    def intercept_unary_unary(self, continuation, client_call_details, request):
        logging.info(f"Request to {client_call_details.method}: {request}")
        response = continuation(client_call_details, request)
        logging.info(f"Response from {client_call_details.method}: {response}")
        return response

class PaymentClient:
    def __init__(self, username):
        self.username = username
        self.gateway_host = GATEWAY_HOST
        self.gateway_port = GATEWAY_PORT
        self.session_tokens = {}
        # Create SSL credentials
        self.client_credentials = grpc.ssl_channel_credentials(root_certificates=ca_certificate)

        self.channel = grpc.insecure_channel(f"{GATEWAY_HOST}:{GATEWAY_PORT}")
        self.channel = grpc.intercept_channel(self.channel, LoggingInterceptor())
        self.gateway_stub = payment_pb2_grpc.PaymentGatewayStub(self.channel)

        self.offline_queue = Queue()
        self.queue_lock = threading.Lock()

        self.is_offline = True  # Start as offline until logged in
        self.reconnect_thread = None

        self.password = None  # Store password for auto-reconnection
        logging.info(f"Client {username} initialized")
    
    def login(self, password):
        logging.info(f"Logging in with username: {self.username}")
        self.password = password  # Store for auto-reconnection
        response = self.gateway_stub.Authenticate_Gateway(
            payment_pb2.AuthRequest(
                username=self.username,
                password=password
            )
        )
        
        if response.success:
            self.session_tokens = response.session_tokens
            self.is_offline = False
            logging.info(f"Login successful. Session token received.")
            # Process pending offline tasks, if any
            self._process_offline_queue()
        else:
            logging.error(f"Login failed: {response.message}")
            
        return response
    
    def _validate_connection(self):
        """Check if client is connected and has a valid session token"""
        return not self.is_offline and self.session_tokens is not None
    
    def check_balance(self, bank_name, account_id):
        if not self._validate_connection():
            logging.warning("Not authenticated. Queuing request for later.")
            self.offline_queue.put({
                'type': 'check_balance',
                'bank_name': bank_name,
                'account_id': account_id,
                'timestamp': datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            })
            return payment_pb2.ClientBalanceResponse(
                success=False,
                message="Client is Offline",
                balance=0.0
            )

        try:
            logging.info(f"Checking balance for {self.username}")
            response = self.gateway_stub.CheckClientBalance(
                payment_pb2.ClientBalanceRequest(
                    session_token=self.session_tokens.get(bank_name, ""),
                    username=self.username,
                    bank_name=bank_name,
                    account_id=account_id
                )
            )

            if response.success:
                logging.info(f"Current balance: {response.balance}")
            else:
                if "Client is Offline" in response.message:
                    logging.warning("Session expired. Going offline.")
                    self.go_offline()
                    self.offline_queue.put({
                        'type': 'check_balance',
                        'bank_name': bank_name,
                        'account_id': account_id,
                        'timestamp': datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    })
                    logging.info("Balance check request queued for later.")
                else:
                    logging.error(f"Failed to get balance: {response.message}")

            return response

        except Exception as e:
            logging.error(f"Unexpected error while checking balance: {str(e)}")
            return payment_pb2.ClientBalanceResponse(
                success=False,
                message=f"Unexpected error: {str(e)}",
                balance=0.0
            )


    def make_payment(self, from_details, to_details, amount, transaction_type, transaction_id, idempotency_key, description="", retry=False):
        if not self._validate_connection():
            logging.warning("Client is offline")
            with self.queue_lock:
                if not retry:
                    self.offline_queue.put({
                        'from_bank': from_details[0],
                        'from_account': from_details[1],
                        'to_bank': to_details[0],
                        'to_account': to_details[1],
                        'amount': amount,
                        'type': transaction_type,
                        'timestamp': datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    })
            return payment_pb2.TransactionResponse(
                success=False,
                message="Client is Offline"
            )

        try:
            logging.info(f"Making payment of {amount} to {to_details[1]} account in {to_details[0]} bank.")
            if transaction_type == payment_pb2.WITHDRAW:
                request = payment_pb2.WithdrawRequest(
                    session_token=self.session_tokens.get(from_details[0], ""),
                    from_account=from_details[1],
                    from_bank=from_details[0],
                    amount=amount,
                    transaction_id=transaction_id,
                    idempotency_key=idempotency_key,
                    username = self.username,
                    password = self.password
                )
                response = self.gateway_stub.ProcessWithdraw(request)
                
            
            if transaction_type == payment_pb2.DEPOSIT:
                request = payment_pb2.DepositRequest(
                    session_token=self.session_tokens.get(to_details[0], ""),
                    to_account=to_details[1],
                    to_bank=to_details[0],
                    amount=amount,
                    transaction_id=transaction_id,
                    idempotency_key=idempotency_key,
                    username = self.username,
                    password = self.password
                )
                response = self.gateway_stub.ProcessDeposit(request)

            if transaction_type == payment_pb2.TRANSFER:
            
                request = payment_pb2.TransactionRequest(
                    session_token=self.session_tokens.get(from_details[0], ""),
                    from_account=from_details[1],
                    from_bank=from_details[0],
                    to_account=to_details[1],
                    to_bank=to_details[0],
                    amount=amount,
                    transaction_id=transaction_id,
                    idempotency_key=idempotency_key,
                    username = self.username,
                    password = self.password
                )
                response = self.gateway_stub.ProcessTransfer(request)


            if response.success:
                logging.info(f"Payment successful.")
            else:
                if "Client is Offline" in response.message:
                    logging.warning("Session expired. Going offline.")
                    self.go_offline()
                    with self.queue_lock:
                        if not retry:
                            self.offline_queue.put({
                                'from_bank': from_details[0],
                                'from_account': from_details[1],
                                'to_bank': to_details[0],
                                'to_account': to_details[1],
                                'amount': amount,
                                'type': transaction_type,
                                'timestamp': datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                            })
                    logging.info("Payment queued for later processing.")
                else:
                    logging.error(f"Payment failed: {response.message}")

            return response

        except Exception as e:
            logging.error(f"Unexpected error while making payment: {str(e)}")
            return payment_pb2.TransactionResponse(
                success=False,
                message=f"Unexpected error: {str(e)}"
            )

    def go_offline(self):
        """Set client to offline mode and start reconnection thread"""
        self.session_tokens = None
        self.is_offline = True
        logging.info("Client is now offline.")
        
        # # Start reconnection thread if not already running
        # if self.reconnect_thread is None or not self.reconnect_thread.is_alive():
        #     self.reconnect_thread = threading.Thread(target=self._attempt_reconnection)
        #     self.reconnect_thread.daemon = True
        #     self.reconnect_thread.start()
    
    def go_online(self, password=None):
        """Attempt to restore online status with login"""
        if password is not None:
            self.password = password
            
        if self.password is None:
            logging.error("Password required for online reconnection")
            return False
            
        try:
            login_response = self.login(self.password)
            if login_response.success:
                logging.info("Successfully reconnected!")
                self._process_offline_queue()
                return True
            else:
                logging.error(f"Failed to reconnect: {login_response.message}")
                return False
        except Exception as e:
            logging.error(f"Reconnection error: {str(e)}")
            return False
     
    def _process_offline_queue(self):
        """Process all queued operations"""
        if self.offline_queue.empty():
            logging.info("No pending offline requests to process")
            return
            
        logging.info(f"Processing {self.offline_queue.qsize()} pending offline requests")
        
        # Process all queued items
        with self.queue_lock:
            while not self.offline_queue.empty():
                request = self.offline_queue.get()
                request_type = request.get('type')
                timestamp = request.get('timestamp')
                
                logging.info(f"Processing offline {request_type} request from {timestamp}")
                
                if request_type == 'check_balance':
                    response = self.check_balance(
                        request.get('bank_name'),
                        request.get('account_id')
                    )
                    logging.info(f"Offline balance check processed: {response.success}, {response.message}")

                elif request_type in [payment_pb2.WITHDRAW, payment_pb2.DEPOSIT, payment_pb2.TRANSFER]:
                    
                    response = self.make_payment(
                        [request.get('from_bank'), request.get('from_account')],
                        [request.get('to_bank'), request.get('to_account')],
                        request.get('amount'),
                        request_type,
                        utils.generate_transaction_id(),
                        utils.generate_idempotency_key(),
                        retry=False
                    )
                    logging.info(f"Offline payment processed: {response.success}, {response.message}")
            
            # Mark this task as done
            # self.offline_queue.task_done()


if __name__ == '__main__':
    import sys
    import getpass
    
    if len(sys.argv) < 2:
        print("Usage: python3 client.py <username> [register|login]")
        sys.exit(1)
    
    username = sys.argv[1]
    
    
    client = PaymentClient(username)
    
    # Determine operation
    operation = "login"
    if len(sys.argv) >= 3:
        operation = sys.argv[2]
    
    if operation == "register":
        print("=== Registration ===")
        bank_name = input("Enter bank name: ")
        account_id = f"ACC{username}"  # In real system, provided by bank
        password = getpass.getpass("Create password: ")
        
        register_response = client.register(bank_name, account_id, username, password)
        if not register_response.success:
            sys.exit(1)
            
        print("Registration successful! You can now login.")
        
    elif operation == "login":
        print("=== Login ===")
        password = getpass.getpass("Password: ")
        
        login_response = client.login(password)
        if not login_response.success:
            sys.exit(1)
            
        print("Login successful!")
        
        # Interactive mode
        while True:
            status = "ONLINE" if not client.is_offline else "OFFLINE"
            print(f"\n=== Client Status: {status} ===")
            print("=== Available Operations ===")
            print("1. Check Balance")
            print("2. Make Payment")
            print("3. Go Offline")
            print("4. Go Online")
            # print("5. Show Pending Tasks")
            print("5. Exit")
            
            choice = input("Enter operation: ")
            
            if choice == "1":
                bank_name = input("Bank name: ")
                account_id = input("Account ID: ")
                response = client.check_balance(bank_name, account_id)
                print(f"Response: {response.message}")
                
            elif choice == "2":
                print("=== Make Payment ===")
                print("Choose which transaction type:")
                print("1. Transfer")
                print("2. Deposit")
                print("3. Withdraw")
                transaction_type = input("Enter transaction type: ")
                
                # Process transaction type selection
                if transaction_type == "1":
                    transaction_type_enum = payment_pb2.TRANSFER
                    from_bank = input("Enter Bank to withdraw from:")
                    from_account = input(f"Enter Account ID in {from_bank}:")
                    to_bank = input("Enter Bank to deposit to:")
                    to_account = input(f"Enter Account ID in {to_bank}:")
                elif transaction_type == "2" or transaction_type == "3":
                    transaction_type_enum = payment_pb2.WITHDRAW if transaction_type=="3" else payment_pb2.DEPOSIT
                    to_bank = input("Enter Bank:")
                    to_account = input(f"Enter Account ID in {to_bank}:")
                    from_bank,from_account = to_bank, to_account
                else:
                    print("Invalid transaction type")
                    continue
                
                # Get transaction details
                try:
                    amount = float(input("Amount: "))
                except ValueError:
                    print("Invalid amount")
                    continue
                
                transaction_id = utils.generate_transaction_id()
                idempotency_key = utils.generate_idempotency_key()
                from_details = [from_bank, from_account]
                to_details = [to_bank, to_account]

                # Check if should use retry mechanism
                print("Do you want to retry this payment if it fails? (y/n)")
                retry = input("Retry? ")
                if retry.lower() == "y":
                    is_retry = True
                    try:
                        print("How many times do you want to retry?")
                        retry_count = int(input("Retry count: "))
                    except ValueError:
                        print("Invalid retry count. Using default of 3.")
                        retry_count = 3
                                        
                    # Execute payment with retries
                    retry_attempt = 0
                    success = False
                    
                    while retry_attempt < retry_count:
                        if retry_attempt > 0:
                            print(f"Retry attempt {retry_attempt}/{retry_count}...")
                        
                        response = client.make_payment(
                            from_details, 
                            to_details,
                            amount, 
                            transaction_type_enum,
                            transaction_id=transaction_id,
                            idempotency_key=idempotency_key,
                            retry=False if retry_attempt==0 else is_retry
                        )
                        
                        retry_attempt += 1
                        if response.success:
                            print(f"Payment successful on attempt {retry_attempt + 1}!")
                            # print(f"Response: {response.message}")
                        else:
                            print(f"Response: {response.message}")
                            
                    if not success:
                        print(f"Payment failed after {retry_count} attempts.")
                else:
                    # Regular payment without retry
                    is_retry=False
                    response = client.make_payment(
                            from_details, 
                            to_details,
                            amount, 
                            transaction_type_enum,
                            transaction_id=transaction_id,
                            idempotency_key=idempotency_key,
                            retry=is_retry
                        )
                    
                    if transaction_type == "1":
                        print(f"Payment status: {response.message}")
                    elif transaction_type == "2":
                        print(f"Deposit status: {response.message}")
                    elif transaction_type == "3":
                        print(f"Withdrawal status: {response.message}")

              
            elif choice == "3":
                print("Going offline...")
                client.go_offline()
                print("Client is now offline. Transactions will be queued.")
                
            elif choice == "4":
                if client.is_offline:
                    print("Going online...")
                    client.go_online()
                    print("Client is now online. Pending transactions will be processed.")
                else:
                    print("Client is already online.")
                
            elif choice == "5":
                print("Exiting...")
                break
                
            else:
                print("Invalid choice. Please try again.")