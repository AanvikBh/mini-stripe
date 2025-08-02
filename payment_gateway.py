import utils
import payment_pb2
import payment_pb2_grpc
import grpc
from concurrent import futures
import time
import logging
import json
import threading
from datetime import datetime, timedelta
from grpc import ServerInterceptor

logging.basicConfig(level=logging.INFO)

class LoggingInterceptor(ServerInterceptor):
    def intercept_service(self, continuation, handler_call_details):
        logging.info(f"Received request: {handler_call_details.method}")
        response = continuation(handler_call_details)
        logging.info(f"Response sent for: {handler_call_details.method}")
        return response

# Global session manager for authentication
session_manager = {}
session_lock = threading.Lock()

# Connected Banks
connected_banks = {}
connected_banks_lock = threading.RLock()

class AuthInterceptor(ServerInterceptor):
    def _authorize(self, method, request):
        if hasattr(request, 'session_token'):
            session_token = request.session_token
            with session_lock:
                username = None
                for user, tokens in session_manager.items():
                    if session_token in tokens:
                        username = user
                        break
            if not username:
                logging.warning("Unauthorized access attempt.")
                return grpc.StatusCode.UNAUTHENTICATED, "Invalid or expired session token"
            if method == "/payment.PaymentGateway/CheckClientBalance" and request.account_id.split('ACC')[-1] != username:
                logging.warning(f"Unauthorized balance check attempt: {username} trying to access {request.account_id}")
                return grpc.StatusCode.PERMISSION_DENIED, "Unauthorized balance access"

            # Prevent unauthorized transactions
            if method == "/payment.PaymentGateway/ProcessWithdraw":
                from_account_owner = request.from_account.split('ACC')[-1]
                # to_account_owner = request.to_account.split('ACC')[-1]
                if from_account_owner!=username:
                    logging.warning(f"Unauthorized transaction attempt: {username} trying to use {request.from_account}")
                    return grpc.StatusCode.PERMISSION_DENIED, "Unauthorized transaction source"

        return None

    def intercept_service(self, continuation, handler_call_details):
        handler = continuation(handler_call_details)
        if handler is None:
            return None

        class AuthInterceptorHandler:
            def __init__(self, handler, auth_interceptor, method):
                self._handler = handler
                self._auth_interceptor = auth_interceptor
                self._method = method
                self.request_streaming = handler.request_streaming
                self.response_streaming = handler.response_streaming
                self.request_deserializer = handler.request_deserializer
                self.response_serializer = handler.response_serializer
                if hasattr(handler, 'unary_unary'):
                    self.unary_unary = self._wrap_unary_unary

            def _wrap_unary_unary(self, request, context):
                error = self._auth_interceptor._authorize(self._method, request)
                if error:
                    context.abort(*error)
                return self._handler.unary_unary(request, context)
        
        return AuthInterceptorHandler(handler, self, handler_call_details.method)

class IdempotencyCache:
    def __init__(self):
        self.items = {}
        self.lock = threading.RLock()
        # self.cleanup_thread = threading.Thread(target=self.cleanup_expired_items, daemon=True)
        # self.cleanup_thread.start()
    
    def set_value(self, key, value, ttl):
        with self.lock:
            # self.items[key] = {'value': value, 'expiration': datetime.utcnow() timedelta(seconds=ttl)}
            self.items[key] = {'value': value}
    
    def get_value(self, key):
        with self.lock:
            if key in self.items:
                return self.items[key]['value']
            else:
                return None

    
    def delete_value(self, key):
        with self.lock:
            if key in self.items:
                del self.items[key]
    
    # def cleanup_expired_items(self):
    #     while True:
    #         time.sleep(10)
    #         with self.lock:
    #             self.items = {k: v for k, v in self.items.items() if v['expiration'] > datetime.utcnow()}

class PaymentGatewayServicer(payment_pb2_grpc.PaymentGatewayServicer):
    def __init__(self, timeout_duration):

        # Store bank connections: {bank_name: (host, port)}
        self.bank_connections = {}
        self.bank_connections_lock = threading.RLock()

        # Store active sessions: {session_token:username}
        self.active_sessions = {}
        self.active_sessions_lock = threading.RLock()


        # # Start session cleanup thread
        self.cleanup_thread = threading.Thread(target=self._session_cleanup_worker, daemon=True)
        self.cleanup_thread.start()

        self.cache = IdempotencyCache()
        self.idempotency_lock = threading.RLock()

        self.timeout_duration = timeout_duration


        # Start the connected banks update thread
        # self.authenticate_clients_thread = threading.Thread(target=self._authenticate_clients_periodically, daemon=True)
        # self.authenticate_clients_thread.start()
        
        logging.info("Payment Gateway initialized")

    def _authenticate_clients_periodically(self):
        """Periodically authenticate all connected clients with banks."""
        while True:
            try:
                with session_lock:
                    clients = list(session_manager.keys())  # Get a snapshot of connected clients
                
                with connected_banks_lock:
                    banks = list(connected_banks.keys())  # Get a snapshot of connected banks
                
                for client in clients:
                    request = payment_pb2.AuthRequest(username=client)

                    for bank_name in banks:
                        bank_stub = self._get_bank_stub(bank_name)
                        
                        if bank_stub is None:
                            logging.warning(f"Skipping authentication with {bank_name}: Connection unavailable")
                            continue

                        try:
                            response = bank_stub.Authenticate(request)
                            if response.success:
                                session_token = response.session_tokens.get(bank_name)

                                if session_token:
                                    with session_lock:
                                        if client not in session_manager:
                                            session_manager[client] = []
                                        session_manager[client].append(session_token)
                                        with session_lock:
                                            if client not in session_manager:
                                                session_manager[client] = []
                                            session_manager[client].append(session_token)

                                    logging.info(f"Authenticated client {client} with {bank_name} - Session Token: {session_token}")

                        except grpc.RpcError as e:
                            logging.error(f"Error authenticating {client} with {bank_name}: {e}")

                ## Sleep before next authentication cycle
                # time.sleep(600)  # Run every 10 minutes

            except Exception as e:
                logging.error(f"Error in authentication thread: {e}")

    def add_bank(self, bank_name, host, port):
        with self.bank_connections_lock:    
            self.bank_connections[bank_name] = (host, port)
            logging.info(f"Added bank {bank_name} at {host}:{port}")
            # Trigger client authentication when a new bank is added
            
    def _session_cleanup_worker(self):
        """Background thread for cleaning up expired sessions."""
        while True:
            try:
                current_time = time.time()
                with self.active_sessions_lock:
                    expired_tokens = [token for token, info in self.active_sessions.items() 
                                    if current_time > info["expiry_time"]]
                    for token in expired_tokens:
                        del self.active_sessions[token]
                        logging.info(f"Cleaned up expired session: {token}")
                
                # Sleep for 5 minutes before next cleanup
                time.sleep(300)
            except Exception as e:
                logging.error(f"Error in session cleanup thread: {e}")


    def NotifyBankStatus(self, request, context):
        """Handles bank connection status updates."""
        status = "connected" if request.status else "disconnected"
        
        with connected_banks_lock and self.bank_connections_lock:
            if request.status:  # Bank is online
                if request.bank_name in self.bank_connections:
                    connected_banks[request.bank_name] = self.bank_connections[request.bank_name]
            else:  # Bank is offline
                connected_banks.pop(request.bank_name, None)

        logging.info(f"Bank '{request.bank_name}' is {status}")
        return payment_pb2.BankStatusResponse(success=True, message=f"Status updated for {request.bank_name}")

    def add_bank(self, bank_name, host, port):
        with self.bank_connections_lock:    
            self.bank_connections[bank_name] = (host, port)
            logging.info(f"Added bank {bank_name} at {host}:{port}")

    def _get_bank_stub(self, bank_name):
        # with self.bank_connections_lock:
        host, port = self.bank_connections[bank_name]
        channel = grpc.insecure_channel(f"{host}:{port}")
        return payment_pb2_grpc.BankServiceStub(channel)

    def _validate_session(self, session_token):

        if not session_token:
            return -1
        user_found = None
        with session_lock:
            for user, tokens in session_manager.items():
                if session_token in tokens:
                    user_found = user

        return user_found

    def Authenticate_Gateway(self, request, context):
        logging.info(f"Authentication request for username: {request.username}")

        session_tokens = {}

        for bank_name in connected_banks.keys():
            bank_stub = self._get_bank_stub(bank_name)
            
            if bank_stub is None:  # Skip if bank is unreachable
                logging.warning(f"Skipping bank {bank_name}: Connection unavailable")
                continue

            try:
                response = bank_stub.Authenticate(request)
                if response.success:
                    session_token = response.session_tokens[bank_name]

                    with session_lock:
                        if request.username not in session_manager:
                            session_manager[request.username] = []
                        session_manager[request.username].append(session_token)

                    session_tokens[bank_name] = session_token
                    logging.info(f"User {request.username} authenticated successfully with bank {bank_name}")
            except grpc.RpcError as e:
                logging.error(f"RPC error while authenticating with {bank_name}: {e}")

        if session_tokens:
            return payment_pb2.AuthResponse(success=True, message="Authentication successful", session_tokens=session_tokens)

        return payment_pb2.AuthResponse(success=False, message="Invalid username or password", session_tokens={})

    def CheckClientBalance(self, request, context):
        logging.info(f"Checking balance for client {request.username}")

        username = self._validate_session(request.session_token)

        if username == -1:
            return payment_pb2.ClientBalanceResponse(
                success=False,
                message="Client is Offline",
                balance=0.0
            )
        if not username or username != request.username:
            return payment_pb2.ClientBalanceResponse(
                success=False,
                message="Invalid or expired session",
                balance=0.0
            )

        # session_info = session_manager[username]
        bank_name = request.bank_name

        bank_stub = self._get_bank_stub(bank_name)
        balance_request = payment_pb2.BalanceRequest(account_id=request.account_id, username=request.username, session_token=request.session_token)
        response = bank_stub.CheckBalance(balance_request)

        if response.success:
            return payment_pb2.ClientBalanceResponse(
                success=True,
                message="Balance retrieved successfully",
                balance=response.balance
            )

        return payment_pb2.ClientBalanceResponse(
            success=False,
            message="Failed to retrieve balance",
            balance=0.0
        )

    def call_bank_service(self, bank_info, request_obj, method_name, deadline):
        try:
            remaining_time = max(0.5, deadline - time.time())
            host, port = bank_info[0], bank_info[1]
            channel = grpc.insecure_channel(f"{host}:{port}")
            stub = payment_pb2_grpc.BankServiceStub(channel)
            
            # Get the method from the stub
            method = getattr(stub, method_name)
            future = method.future(request_obj, timeout=remaining_time)
            return future.result()
        except grpc.RpcError as e:
            if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                logging.error(f"Timeout calling {method_name} on {bank_info}")
                return None
            else:
                logging.error(f"Error calling {method_name} on {bank_info}: {e}")
                return None
        except Exception as e:
            logging.error(f"Unexpected error in {method_name} on {bank_info}: {e}")
            return None

    def ProcessTransfer(self, request, context):
        """Two-Phase Commit for transfers between banks."""
        # Use a context manager with timeout
        # Track acquired locks to ensure proper release order
        acquired_locks = []
        
        try:
            # Handle idempotency with proper lock acquisition
            # Always acquire locks in a consistent order to prevent deadlocks
            self.idempotency_lock.acquire()
            acquired_locks.append(self.idempotency_lock)
            
            value_dict=self.cache.get_value(request.idempotency_key)
            if value_dict:
                if value_dict['value']=='in_progress':
                    return payment_pb2.TransactionResponse(success=True, message="Transaction in process")
                else:
                    return payment_pb2.TransactionResponse(success=True, message=f"Transaction already processed. Response {value_dict['value']}")
            self.cache.set_value(request.idempotency_key, "in_progress", 30)
            
            # Release idempotency lock as soon as possible
            self.idempotency_lock.release()
            acquired_locks.remove(self.idempotency_lock)
            
            # Validate banks are connected - use lock with timeout to prevent deadlock
            if not connected_banks_lock.acquire(timeout=5):
                self.clear_idempotency_key(request.idempotency_key)
                return payment_pb2.TransactionResponse(success=False, message="System busy, try again later")
            
            acquired_locks.append(connected_banks_lock)
            
            # Get bank information while holding the lock
            if request.from_bank not in connected_banks or request.to_bank not in connected_banks:
                self.clear_idempotency_key(request.idempotency_key)
                return payment_pb2.TransactionResponse(success=False, message="One or both banks not connected")
                
            # Store bank connection info locally to minimize lock duration
            from_bank_info = connected_banks.get(request.from_bank)
            to_bank_info = connected_banks.get(request.to_bank)
            
            # Release the lock as soon as possible
            connected_banks_lock.release()
            acquired_locks.remove(connected_banks_lock)
            
            # Create a deadline for the entire transaction
            deadline = time.time() + self.timeout_duration
            
            # Helper function to make gRPC calls with timeout
            # Step 1: Prepare Phase - Two-phase commit preparation
            # Prepare both banks concurrently
            with futures.ThreadPoolExecutor(max_workers=2) as executor:
                # Prepare source bank (withdraw)
                prepare_src_future = executor.submit(
                    self.call_bank_service,
                    from_bank_info,
                    payment_pb2.TwoPhaseRequest(
                        session_token=request.session_token,
                        account=request.from_account,
                        bank=request.from_bank,
                        amount=request.amount,
                        transaction_id=request.transaction_id,
                        idempotency_key=request.idempotency_key,
                        transaction_type="withdraw"
                    ),
                    "TwoPhaseCommit", 
                    deadline
                )
                
                # Prepare destination bank (deposit)
                prepare_dest_future = executor.submit(
                    self.call_bank_service,
                    to_bank_info,
                    payment_pb2.TwoPhaseRequest(
                        session_token=request.session_token,
                        account=request.to_account,
                        bank=request.to_bank,
                        amount=request.amount,
                        transaction_id=request.transaction_id,
                        idempotency_key=request.idempotency_key,
                        transaction_type="deposit"
                    ),
                    "TwoPhaseCommit", 
                    deadline
                )
                
                # Wait for both to complete
                prepare_src_res = prepare_src_future.result()
                prepare_dest_res = prepare_dest_future.result()
            
            # Check if preparation was successful
            if not prepare_src_res or not prepare_src_res.confirmation:
                self.clear_idempotency_key(request.idempotency_key)
                return payment_pb2.TransactionResponse(success=False, message="Source bank preparation failed")
            
            if not prepare_dest_res or not prepare_dest_res.confirmation:
                # Rollback the source bank if needed
                rollback_src = self.call_bank_service(
                    from_bank_info,
                    payment_pb2.WithdrawRequest(
                        session_token=request.session_token,
                        from_account=request.from_account,
                        from_bank=request.from_bank,
                        amount=request.amount,
                        transaction_id=request.transaction_id,
                        idempotency_key=request.idempotency_key,
                        username=request.username,
                        password=request.password
                    ),
                    "RollbackTransaction", 
                    deadline
                )
                self.clear_idempotency_key(request.idempotency_key)
                return payment_pb2.TransactionResponse(success=False, message="Destination bank preparation failed")

            # Step 2: Commit Phase - Execute the transaction
            try:
                # Execute withdraw
                withdraw_req = payment_pb2.WithdrawRequest(
                    session_token=request.session_token,
                    from_account=request.from_account,
                    from_bank=request.from_bank,
                    amount=request.amount,
                    transaction_id=request.transaction_id,
                    idempotency_key=request.idempotency_key,
                    username=request.username,
                    password=request.password
                )
                withdraw_res = self.call_bank_service(from_bank_info, withdraw_req, "ProcessWithdraw", deadline)
                
                if not withdraw_res or not withdraw_res.success:
                    self.clear_idempotency_key(request.idempotency_key)
                    return payment_pb2.TransactionResponse(success=False, message="Withdrawal failed")
                
                # Execute deposit
                deposit_req = payment_pb2.DepositRequest(
                    session_token=request.session_token,
                    to_account=request.to_account,
                    to_bank=request.to_bank,
                    amount=request.amount,
                    transaction_id=request.transaction_id,
                    idempotency_key=request.idempotency_key,
                    username=request.username,
                    password=request.password
                )
                deposit_res = self.call_bank_service(to_bank_info, deposit_req, "ProcessDeposit", deadline)
                
                if not deposit_res or not deposit_res.success:
                    # Rollback the withdrawal
                    rollback_req = payment_pb2.DepositRequest(
                        session_token=request.session_token,
                        to_account=request.from_account,
                        to_bank=request.from_bank,
                        amount=request.amount,
                        transaction_id=request.transaction_id,
                        idempotency_key=f"{request.idempotency_key}_rollback",
                        username=request.username,
                        password=request.password
                    )
                    rollback_res = self.call_bank_service(from_bank_info, rollback_req, "ProcessDeposit", deadline)
                    self.clear_idempotency_key(request.idempotency_key)
                    return payment_pb2.TransactionResponse(success=False, message="Deposit failed, rolled back the withdrawal")
                
                # Mark the transaction as complete in the cache
                self.update_idempotency_key(request.idempotency_key, "completed", 86400)  # Keep for 24 hours
                
                # Transaction successful
                return payment_pb2.TransactionResponse(success=True, message="Transaction successful")
            
            except Exception as e:
                logging.error(f"Error in ProcessTransfer commit phase: {e}")
                # Attempt rollback if something unexpected happens
                try:
                    rollback_req = payment_pb2.DepositRequest(
                        session_token=request.session_token,
                        to_account=request.from_account,
                        to_bank=request.from_bank,
                        amount=request.amount,
                        transaction_id=request.transaction_id,
                        idempotency_key=request.idempotency_key,
                        username=request.username,
                        password=request.password
                    )
                    self.call_bank_service(from_bank_info, rollback_req, "ProcessDeposit", deadline)
                except Exception as rollback_err:
                    logging.error(f"Rollback also failed: {rollback_err}")
                    
                self.clear_idempotency_key(request.idempotency_key)
                return payment_pb2.TransactionResponse(success=False, message=f"Transaction failed: {str(e)}")
                
        except Exception as e:
            logging.error(f"Unexpected error in ProcessTransfer: {e}")
            return payment_pb2.TransactionResponse(success=False, message="Internal system error")
        
        finally:
            # Release any remaining locks in reverse order of acquisition (LIFO)
            for lock in reversed(acquired_locks):
                try:
                    lock.release()
                except Exception as e:
                    logging.error(f"Error releasing lock: {e}")

    # Helper methods for cache operations to ensure thread safety
    def clear_idempotency_key(self, key):
        """Thread-safe method to delete a key from cache"""
        try:
            self.idempotency_lock.acquire()
            self.cache.delete_value(key)
        finally:
            self.idempotency_lock.release()

    def update_idempotency_key(self, key, value, ttl=30):
        """Thread-safe method to update a key in cache"""
        try:
            self.idempotency_lock.acquire()
            self.cache.set_value(key, value, ttl)
        finally:
            self.idempotency_lock.release()

    def get_bank_ports(self, bank):
        with self.bank_connections_lock:
            host, port = self.bank_connections[bank]
        return host, port

    def ProcessWithdraw(self, request, context):
        logging.info(f"Processing withdrawal for account: {request.from_account} in bank: {request.from_bank}")

        acquired_locks = []

        try:
            # Handle idempotency
            self.idempotency_lock.acquire()
            acquired_locks.append(self.idempotency_lock)
            value_dict=self.cache.get_value(request.idempotency_key)
            if value_dict:
                if value_dict['value']=='in_progress':
                    return payment_pb2.TransactionResponse(success=True, message="Transaction in process")
                else:
                    return payment_pb2.TransactionResponse(success=True, message=f"Transaction already processed. Response {value_dict['value']}")
            self.cache.set_value(request.idempotency_key, "in_progress", 30)
            self.idempotency_lock.release()
            acquired_locks.remove(self.idempotency_lock)

            # Ensure bank is connected
            if not connected_banks_lock.acquire(timeout=5):
                logging.warning("System busy, could not acquire bank connection lock.")
                self.clear_idempotency_key(request.idempotency_key)
                return payment_pb2.TransactionResponse(success=False, message="System busy, try again later")

            acquired_locks.append(connected_banks_lock)

            # Check if bank is connected
            if request.from_bank not in connected_banks:
                logging.error(f"Bank {request.from_bank} is not connected.")
                self.clear_idempotency_key(request.idempotency_key)
                return payment_pb2.TransactionResponse(success=False, message="Bank not connected")

            # Get bank host and port
            from_bank_host, from_bank_port = connected_banks[request.from_bank]
            logging.info(f"Connecting to bank {request.from_bank} at {from_bank_host}:{from_bank_port}")

            # Release bank lock as soon as possible
            connected_banks_lock.release()
            acquired_locks.remove(connected_banks_lock)

            # Set timeout for transaction
            deadline = time.time() + self.timeout_duration

            # Prepare withdraw request
            withdraw_req = payment_pb2.WithdrawRequest(
                session_token=request.session_token,
                from_account=request.from_account,
                from_bank=request.from_bank,
                amount=request.amount,
                transaction_id=request.transaction_id,
                idempotency_key=request.idempotency_key,
                username=request.username,
                password=request.password
            )

            # Call bank service
            withdraw_res = self.call_bank_service((from_bank_host, from_bank_port), withdraw_req, "ProcessWithdraw", deadline)

            if not withdraw_res or not withdraw_res.success:
                logging.error(f"Withdrawal failed at bank {request.from_bank}")
                self.clear_idempotency_key(request.idempotency_key)
                return payment_pb2.TransactionResponse(success=False, message="Withdrawal failed")

            logging.info(f"Withdrawal successful for account {request.from_account} in bank {request.from_bank}")

            # Mark transaction as completed
            self.update_idempotency_key(request.idempotency_key, "completed", 86400)

            return payment_pb2.TransactionResponse(success=True, message="Withdrawal successful")

        except Exception as e:
            logging.exception(f"Unexpected error in ProcessWithdraw: {e}")
            return payment_pb2.TransactionResponse(success=False, message="Internal system error")

        finally:
            # Ensure all locks are released
            for lock in reversed(acquired_locks):
                try:
                    lock.release()
                except Exception as e:
                    logging.error(f"Error releasing lock: {e}")

    def ProcessDeposit(self, request, context):
        logging.info(f"Processing deposit for account: {request.to_account} in bank: {request.to_bank}")

        acquired_locks = []

        try:
            # Handle idempotency
            self.idempotency_lock.acquire()
            acquired_locks.append(self.idempotency_lock)

            value_dict=self.cache.get_value(request.idempotency_key)
            if value_dict:
                if value_dict['value']=='in_progress':
                    return payment_pb2.TransactionResponse(success=True, message="Transaction in process")
                else:
                    return payment_pb2.TransactionResponse(success=True, message=f"Transaction already processed. Response {value_dict['value']}")
            self.cache.set_value(request.idempotency_key, "in_progress", 30)

            self.idempotency_lock.release()
            acquired_locks.remove(self.idempotency_lock)

            # Ensure bank is connected
            if not connected_banks_lock.acquire(timeout=5):
                logging.warning("System busy, could not acquire bank connection lock.")
                self.clear_idempotency_key(request.idempotency_key)
                return payment_pb2.TransactionResponse(success=False, message="System busy, try again later")

            acquired_locks.append(connected_banks_lock)

            # Check if bank is connected
            if request.to_bank not in connected_banks:
                logging.error(f"Bank {request.to_bank} is not connected.")
                self.clear_idempotency_key(request.idempotency_key)
                return payment_pb2.TransactionResponse(success=False, message="Bank not connected")

            # Get bank host and port
            to_bank_host, to_bank_port = connected_banks[request.to_bank]
            logging.info(f"Connecting to bank {request.to_bank} at {to_bank_host}:{to_bank_port}")

            # Release bank lock as soon as possible
            connected_banks_lock.release()
            acquired_locks.remove(connected_banks_lock)

            # Set timeout for transaction
            deadline = time.time() + self.timeout_duration

            # Prepare deposit request
            deposit_req = payment_pb2.DepositRequest(
                session_token=request.session_token,
                to_account=request.to_account,
                to_bank=request.to_bank,
                amount=request.amount,
                transaction_id=request.transaction_id,
                idempotency_key=request.idempotency_key,
                username=request.username,
                password=request.password
            )

            # Call bank service
            deposit_res = self.call_bank_service((to_bank_host, to_bank_port), deposit_req, "ProcessDeposit", deadline)

            if not deposit_res or not deposit_res.success:
                logging.error(f"Deposit failed at bank {request.to_bank}")
                self.clear_idempotency_key(request.idempotency_key)
                return payment_pb2.TransactionResponse(success=False, message="Deposit failed")

            logging.info(f"Deposit successful for account {request.to_account} in bank {request.to_bank}")

            # Mark transaction as completed
            self.update_idempotency_key(request.idempotency_key, "completed", 86400)

            return payment_pb2.TransactionResponse(success=True, message="Deposit successful")

        except Exception as e:
            logging.exception(f"Unexpected error in ProcessDeposit: {e}")
            return payment_pb2.TransactionResponse(success=False, message="Internal system error")

        finally:
            # Ensure all locks are released
            for lock in reversed(acquired_locks):
                try:
                    lock.release()
                except Exception as e:
                    logging.error(f"Error releasing lock: {e}")

def serve(port, bank_config):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10), 
                         interceptors=[LoggingInterceptor(), AuthInterceptor()])
    gateway_servicer = PaymentGatewayServicer(timeout_duration=3)

    for bank in bank_config:
        gateway_servicer.add_bank(bank["bank_name"], bank["host"], bank["port"])

    payment_pb2_grpc.add_PaymentGatewayServicer_to_server(gateway_servicer, server)
    server.add_insecure_port(f'[::]:{port}')
    server.start()
    logging.info(f"Payment Gateway started on port {port}")

    try:
        while True:
            time.sleep(86400)
    except KeyboardInterrupt:
        server.stop(0)

if __name__ == '__main__':
    import sys

    if len(sys.argv) != 3:
        print("Usage: python payment_gateway.py <port> <bank_config_file>")
        sys.exit(1)

    port = int(sys.argv[1])

    with open(sys.argv[2], 'r') as f:
        bank_config = json.load(f)

    serve(port, bank_config)
