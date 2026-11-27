/**
 * Publishes a transaction message to Kafka partitioned by tenant and account.
 *
 * @param {import('kafkajs').Producer} producer
 * @param {string} topic
 * @param {{ tenant_id: string, account_id: string }} message
 */
export async function publish(producer, topic, message) {
  const key = `${encodeURIComponent(message.tenant_id)}:${encodeURIComponent(message.account_id)}`;
  await producer.send({
    topic,
    acks: -1,
    messages: [
      {
        key,
        value: JSON.stringify(message)
      }
    ]
  });
}
