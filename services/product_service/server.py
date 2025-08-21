import os
import sys
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..')))

import grpc
from concurrent import futures
import ecommerce_pb2
import ecommerce_pb2_grpc


# Each product: {"name": str, "price": float, "stock": int}
products_db = []


class ProductService(ecommerce_pb2_grpc.ProductServiceServicer):
    def AddProduct(self, request, context):
        if not request.name or request.price <= 0 or request.stock < 0:
            return ecommerce_pb2.ProductResponse(message="Invalid product fields", success=False)
        products_db.append({"name": request.name, "price": request.price, "stock": request.stock})
        return ecommerce_pb2.ProductResponse(message="Product added", success=True)

    def ListProducts(self, request, context):
        products = [
            ecommerce_pb2.Product(name=p["name"], price=p["price"], stock=p["stock"])
            for p in products_db
        ]
        return ecommerce_pb2.ProductListResponse(products=products)


def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    ecommerce_pb2_grpc.add_ProductServiceServicer_to_server(ProductService(), server)
    server.add_insecure_port('[::]:50052')
    server.start()
    print("Product Service running on port 50052")
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
