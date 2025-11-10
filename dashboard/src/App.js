import React, { useEffect, useState } from "react";
import axios from "axios";
import "./App.css";

function App() {
  const [orders, setOrders] = useState([]);
  const [selectedOrder, setSelectedOrder] = useState(null);

  // Fetch all orders
  useEffect(() => {
    fetchOrders();
    const interval = setInterval(fetchOrders, 4000); // refresh every 4s
    return () => clearInterval(interval);
  }, []);

  const fetchOrders = async () => {
    const res = await axios.get("http://localhost:4000/orders");
    setOrders(res.data);
  };

  const viewOrder = async (orderId) => {
    const res = await axios.get(`http://localhost:4000/orders/${orderId}`);
    setSelectedOrder(res.data);
  };

  return (
    <div className="App">
      <h1>📦 E-Commerce Order Tracking Dashboard</h1>

      <div className="orders-container">
        <div className="orders-list">
          <h2>All Orders</h2>
          {orders.map((o) => (
            <div
              key={o.orderId}
              className="order-card"
              onClick={() => viewOrder(o.orderId)}
            >
              <h3>{o.orderId}</h3>
              <p>Status: <strong>{o.status}</strong></p>
            </div>
          ))}
        </div>

        <div className="order-timeline">
          {selectedOrder ? (
            <>
              <h2>Order Timeline: {selectedOrder.orderId}</h2>
              <ul>
                {selectedOrder.events.map((e, idx) => (
                  <li key={idx}>
                    <span>{e.type}</span> —{" "}
                    <small>{new Date(e.timestamp).toLocaleString()}</small>
                  </li>
                ))}
              </ul>
            </>
          ) : (
            <p>Select an order to view timeline.</p>
          )}
        </div>
      </div>
    </div>
  );
}

export default App;
