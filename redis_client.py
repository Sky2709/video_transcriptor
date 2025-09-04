import redis
from redis.exceptions import ConnectionError

class RedisClient:
    _instance = None

    def __init__(self, host='localhost', port=6379, db=0):
        try:
            self.client = redis.Redis(host=host, port=port, db=db)
            if self.client.ping():  # test connection
                print("✅ Connected to Redis successfully")
        except ConnectionError as e:
            print("❌ Could not connect to Redis:", e)
            raise

    @classmethod
    def get_instance(cls):
        if cls._instance is None:
            cls._instance = RedisClient()
        return cls._instance.client
