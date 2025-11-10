import express from "express";
import mongoose from "mongoose";
import { Kafka } from "kafkajs";

const app = express();
app.use(express.json());

// Connect to MongoDB
await mongoose.connect("mongodb://localhost:27017/ecommerce");

// Define the Order model
const Order = mongoose.model(
  "Order",
  new mongoose.Schema({
    orderId: String,
    items: [String],
    amount: Number,
    status: String,
    events: [Object],
  })
);

// Kafka setup
const kafka = new Kafka({ clientId: "shipping-service", brokers: ["localhost:9092"] });
const consumer = kafka.consumer({ groupId: "shipping-group" });
const producer = kafka.producer();

await consumer.connect();
await producer.connect();

// Subscribe to payment_processed topic
await consumer.subscribe({ topic: "payment_processed", fromBeginning: true });

await consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    const { orderId, paymentSuccess } = JSON.parse(message.value.toString());
    console.log(`🚚 Received payment confirmation for order: ${orderId}`);

    if (!paymentSuccess) {
      console.log(`❌ Payment failed for ${orderId}, skipping shipping.`);
      return;
    }

    try {
      // Simulate shipping delay
      await new Promise((res) => setTimeout(res, 2000));

      // Update MongoDB order
      const order = await Order.findOneAndUpdate(
        { orderId },
        {
          $set: { status: "ORDER_SHIPPED" },
          $push: { events: { type: "ORDER_SHIPPED", timestamp: new Date() } },
        },
        { new: true }
      );

      // Publish order_shipped event
      await producer.send({
        topic: "order_shipped",
        messages: [{ key: orderId, value: JSON.stringify({ orderId }) }],
      });

      console.log(`✅ Order shipped: ${orderId}`);
    } catch (error) {
      console.error("❌ Shipping Service error:", error);
    }
  },
});

app.listen(4003, () => console.log("🚚 Shipping Service running on port 4003"));
