import express from "express";
import mongoose from "mongoose";
import { Kafka } from "kafkajs";

const app = express();
app.use(express.json());

// MongoDB connection
await mongoose.connect("mongodb://localhost:27017/ecommerce");

// Define Order schema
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
const kafka = new Kafka({ clientId: "payment-service", brokers: ["localhost:9092"] });
const consumer = kafka.consumer({ groupId: "payment-group" });
const producer = kafka.producer();

await consumer.connect();
await producer.connect();

// Subscribe to inventory_reserved
await consumer.subscribe({ topic: "inventory_reserved", fromBeginning: true });

await consumer.run({
  eachMessage: async ({ topic, partition, message }) => {
    const { orderId } = JSON.parse(message.value.toString());
    console.log(`💳 Processing payment for order: ${orderId}`);

    try {
      // Simulate payment processing (success)
      const paymentSuccess = true;

      const order = await Order.findOneAndUpdate(
        { orderId },
        {
          $set: {
            status: paymentSuccess ? "PAYMENT_SUCCESS" : "PAYMENT_FAILED",
          },
          $push: {
            events: {
              type: paymentSuccess ? "PAYMENT_SUCCESS" : "PAYMENT_FAILED",
              timestamp: new Date(),
            },
          },
        },
        { new: true }
      );

      // Publish payment_processed event
      await producer.send({
        topic: "payment_processed",
        messages: [{ key: orderId, value: JSON.stringify({ orderId, paymentSuccess }) }],
      });

      console.log(`✅ Payment processed for order: ${orderId}`);
    } catch (error) {
      console.error("❌ Payment Service error:", error);
    }
  },
});

app.listen(4002, () => console.log("💳 Payment Service running on port 4002"));
