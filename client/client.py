import os
import sys
import time

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

import grpc
import ecommerce_pb2
import ecommerce_pb2_grpc


USER_ADDR = os.getenv("USER_ADDR", "localhost:50051")
PRODUCT_ADDR = os.getenv("PRODUCT_ADDR", "localhost:50052")
ORDER_ADDR = os.getenv("ORDER_ADDR", "localhost:50053")


def run():
    print("Connecting to services...")
    user_stub = ecommerce_pb2_grpc.UserServiceStub(grpc.insecure_channel(USER_ADDR))
    product_stub = ecommerce_pb2_grpc.ProductServiceStub(grpc.insecure_channel(PRODUCT_ADDR))
    order_stub = ecommerce_pb2_grpc.OrderServiceStub(grpc.insecure_channel(ORDER_ADDR))

    print("Registering user 'xyz' ...")
    res = user_stub.RegisterUser(ecommerce_pb2.UserRequest(username="xyz", password="pass123"))
    print("UserService.RegisterUser ->", res.message, res.success)

    print("Adding product 'abc' ...")
    res = product_stub.AddProduct(ecommerce_pb2.ProductRequest(name="abc", price=100.0, stock=10))
    print("ProductService.AddProduct ->", res.message, res.success)

    plist = product_stub.ListProducts(ecommerce_pb2.Empty())
    print("ProductService.ListProducts ->", [f"{p.name} ₹{p.price} ({p.stock})" for p in plist.products])

    print("Placing order for 'xyz' -> 'abc' x1 ...")
    order_resp = order_stub.PlaceOrder(
        ecommerce_pb2.OrderRequest(username="xyz", product_name="abc", quantity=1)
    )
    print("OrderService.PlaceOrder ->", order_resp.message, order_resp.success)

    order_id = order_resp.message.split()[1]

    # 5) Poll status
    print(f"Polling status for order {order_id} ...")
    for _ in range(20):
        status_resp = order_stub.GetOrderStatus(ecommerce_pb2.OrderStatusRequest(order_id=order_id))
        print("OrderService.GetOrderStatus ->", status_resp.order_id, status_resp.status)
        if status_resp.status in ("COMPLETED", "FAILED", "ERROR"):
            break
        time.sleep(0.75)

    print("Done.")


if __name__ == "__main__":
    run()
