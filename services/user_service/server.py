import os
import sys
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..')))

import grpc
from concurrent import futures
import ecommerce_pb2
import ecommerce_pb2_grpc


users_db = {}  # {username: password}


class UserService(ecommerce_pb2_grpc.UserServiceServicer):
    def RegisterUser(self, request, context):
        if not request.username or not request.password:
            return ecommerce_pb2.UserResponse(message="Username and password required", success=False)
        if request.username in users_db:
            return ecommerce_pb2.UserResponse(message="User already exists", success=False)
        users_db[request.username] = request.password
        return ecommerce_pb2.UserResponse(message="User registered", success=True)

    def LoginUser(self, request, context):
        if users_db.get(request.username) == request.password:
            return ecommerce_pb2.UserResponse(message="Login successful", success=True)
        return ecommerce_pb2.UserResponse(message="Invalid credentials", success=False)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    ecommerce_pb2_grpc.add_UserServiceServicer_to_server(UserService(), server)
    server.add_insecure_port('[::]:50051')
    server.start()
    print("User Service running on port 50051")
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
