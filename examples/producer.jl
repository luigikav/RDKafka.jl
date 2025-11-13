using RDKafka
import RDKafka.produce

p = KafkaProducer("te-test-vm-app-01.mgt:9092")
partition = 0
produce(p, "quickstart-events", partition, "message key", "message payload")
RDKafka.flush(p, 5000)