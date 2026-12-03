import { Broker } from "./broker.js";

export class TopicBroker<T = string> {
  private topics = new Map<string, Broker<T>>();

  getOrCreateTopic(name: string): Broker<T> {
    let broker = this.topics.get(name);

    if (!broker) {
      broker = new Broker<T>();
      this.topics.set(name, broker);
    }

    return broker;
  }
}
