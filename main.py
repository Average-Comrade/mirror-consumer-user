from redis_queue import Consumer
from redis import Redis
from neo4j_birtix_db_repo.repos import UserRepository
from neo4j_birtix_db_repo.models import UserPayload, UserFilter
from neo4j import GraphDatabase

URI = "bolt://localhost:7690"
AUTH = ("neo4j", "password")
redis = Redis('localhost', 6378, decode_responses=True)
driver = GraphDatabase.driver(URI, auth=AUTH)


class UserConsumer(Consumer):
    def __init__(self, users_repo: UserRepository, redis, stream_key, group_name, consumer, buffer_size, fulsh_time):
        super().__init__(redis, stream_key, group_name, consumer, buffer_size, fulsh_time)
        self.repo = users_repo

    def handle_batch(self, batch):
        self.repo.upsert_batch([UserPayload(**users_tuple[1]) for users_tuple in batch])


users_repo = UserRepository(driver)

users_consumer = UserConsumer(users_repo, redis, "users", "group", "users", 1000, 1)

users_consumer.run()


