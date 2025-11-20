import csv
import re
import sys
from traceback import print_stack
from isort import file
import redis
from redis.commands.search.field import TextField, NumericField, TagField
from redis.commands.search.index_definition import IndexDefinition, IndexType
from redis.commands.search.query import Query

class Redis_Client():
    redis = None
    INDEX_NAME = "user_idx"

    def __init__(self):
        self.redis = None

    # 1. Write the method connect() to create a connection to Redis. [5]
    def connect(self):
        """
        Connect to redis with "host", "port", "db", "username" and "password".
        """
        try:
            self.redis = redis.Redis(
                host='redis-19694.crce263.ap-south-1-1.ec2.cloud.redislabs.com',
                port=19694,
                username='default',
                password='QgH64gn1UKVtJxl8ESFSGtv5crwTvWbO',
                db=0,
                decode_responses=True
            )
            # Test connection
            self.redis.ping()
            print("Connect to Redis. Successful connection confirmed.")
        except Exception as e:
            print(f"Error connecting to Redis: {e}")
            print_stack()

    # 2. Write the methods load_users() and load_scores() to load the data. [5]
    def load_users(self, file):
        result = 0
        try:
            with open(file, "r") as f:
                for line in f:
                    parts = line.strip().split('" "')
                    parts = [p.replace('"', '') for p in parts]

                    key = parts[0]
                    fields = parts[1:]

                    user_hash = {}
                    for i in range(0, len(fields), 2):
                        user_hash[fields[i]] = fields[i+1]

                    self.redis.hset(key, mapping=user_hash)
                    result += 1

            print("Load data for users:", result)
            return result

        except Exception as e:
            print("Error loading users:", e)
            return 0

    def load_scores(self, file):
        pipe = self.redis.pipeline()
        with open(file, "r") as f:
            next(f)
            for row in f:
                uid, score, board = row.strip().split(",")
                zkey = f"leaderboard:{board}"
                pipe.zadd(zkey, {uid: int(score)})

        result = pipe.execute()
        print("Loaded data for scores.")
        return result


    # 3. Write the method query1() that returns all the attributes of the user by usr. [5]
    def query1(self, usr):
        """
        Return all the attribute of the user by usr (user:ID).
        Redis Command: HGETALL user:{usr}
        """
        print(f"Executing query 1. Return all attributes of user:{usr}")
        user_key = f"user:{usr}"
        # HGETALL retrieves all fields and values from the Hash
        result = self.redis.hgetall(user_key)
        
        if result:
            print(f"Result for {user_key}: {result}")
        else:
            print(f"User ID {usr} not found.")
            
        return result

    # 4. Write the method query2() that the coordinate (longitude and latitude) of the user by the usr. [5]
    def query2(self, usr):
        """
        Return the coordinate (longitude and latitude) of the user by the usr.
        Redis Command: HMGET user:{usr} longitude latitude
        """
        print(f"Executing query 2. Return coordinates for user:{usr}")
        user_key = f"user:{usr}"
        
        coordinates = self.redis.hmget(user_key, ['longitude', 'latitude'])
        
        result = {
            'longitude': coordinates[0], 
            'latitude': coordinates[1]
        } if all(c is not None for c in coordinates) else f"User ID {usr} or coordinates not found."
        
        print(result)
        return result

    # 5. Write the method query3() that get the keys and last names of the users whose ids do not start with an odd number. [5]
    def query3(self):
        """
        Get the keys and last names of the users whose ids do not start with an odd number.
        Uses SCAN starting at cursor 1280. We iterate once with a small count.
        Non-odd starting digits are: 0, 2, 4, 6, 8.
        """
        print("Executing query 3.")
        
        # Parameters for a single scan iteration as requested
        initial_cursor = 1280
        count_limit = 10 
        match_pattern = "user:*"
        
        user_keys = []
        user_lastnames = []

        try:
            # Perform a single scan operation
            next_cursor, keys = self.redis.scan(initial_cursor, match=match_pattern, count=count_limit)
            
            # Filter keys whose numerical ID does NOT start with an odd digit (1, 3, 5, 7, 9)
            valid_keys = []
            for key in keys:
                # Extract the numeric part of the key: 'user:123' -> '123'
                try:
                    user_id_str = key.split(':')[1]
                    if user_id_str and user_id_str[0] in '02468':
                        valid_keys.append(key)
                except IndexError:
                    continue
            
            # Fetch last_name for valid keys using a pipeline
            if valid_keys:
                pipeline = self.redis.pipeline()
                for key in valid_keys:
                    pipeline.hget(key, 'last_name')
                last_names = pipeline.execute()
                
                # Store the results, pairing the key with the fetched last name
                user_keys = valid_keys
                user_lastnames = last_names

            # Format the output for the console
            result_lastnames = [f"{k}: {l}" for k, l in zip(user_keys, user_lastnames)]

            print(f"Scan started at cursor {initial_cursor}, returned {len(keys)} keys.")
            print(f"Filtered keys (ID not starting with odd number) and last names:")
            for item in result_lastnames:
                print(f"* {item}")

            # Return the raw keys and last names list as requested by the method signature
            return user_keys, user_lastnames
        except Exception as e:
            print(f"Error executing query 3: {e}")
            print_stack()
            return [], []

    # 6. Write the method query4() that returns the female in China or Russia with a latitude between 40 and 46. [5]
    def query4(self):
        """
        Return the female in China or Russia with the latitude between 40 and 46.
        Requires setting up a RediSearch index.
        """
        print("Executing query 4. Using RedisSearch.")
        
        # 1. Define and Create the Index
        try:
            schema = (
                TextField("gender"),
                TagField("country"), 
                NumericField("latitude"),
                TextField("first_name"),
                TextField("last_name"),
            )
            
            # The index will be on keys starting with "user:" and stored as Hash type
            definition = IndexDefinition(prefix=["user:"], index_type=IndexType.HASH)

            try:
                self.redis.ft(self.INDEX_NAME).create_index(schema, definition=definition)
                print(f"RediSearch Index '{self.INDEX_NAME}' created successfully.")
            except redis.exceptions.ResponseError as e:
                # Allow 'Index already exists' error
                if 'Index already exists' not in str(e):
                    raise
            
            # 2. Execute the Query: 
            query_str = "(@gender:female) (@country:{China|Russia}) (@latitude:[40 46])"
            
            # Only return the fields we need to reduce payload size
            query = (
                Query(query_str)
                .return_fields("id", "first_name", "last_name", "country", "latitude")
                .paging(0, 500) 
            )
            
            result = self.redis.ft(self.INDEX_NAME).search(query)
            
            # 3. Format Output
            docs = []
            for doc in result.docs:
                docs.append({
                    'user_id': doc.id.split(':')[-1],
                    'first_name': doc.first_name,
                    'last_name': doc.last_name,
                    'country': doc.country,
                    'latitude': float(doc.latitude)
                })

            print(f"Total results found: {result.total}")
            for doc in docs:
                 print(doc)

            return docs
            
        except Exception as e:
            # Handle cases where RediSearch module (RediSearch) is not loaded or other errors
            if "unknown command 'FT.CREATE'" in str(e) or "unknown command 'FT.SEARCH'" in str(e):
                 return f"Error: RedisSearch module is not loaded on the Redis server. Cannot execute Query 4. Details: {e}"
            print_stack()
            return f"An unexpected error occurred: {e}"


    # 7. Get the email ids of the top 10 players (in terms of score) in leaderboard:2. [5]
    def query5(self):
        """
        Get the email ids of the top 10 players in leaderboard:2.
        Redis Commands: ZREVRANGE and HMGET.
        """
        print("Executing query 5. Top 10 players in leaderboard:2.")
        leaderboard_key = "leaderboard:2"
        
        try:
            top_players_with_scores = self.redis.zrevrange(
                leaderboard_key, 0, 9, withscores=True
            )
            
            if not top_players_with_scores:
                print(f"Leaderboard {leaderboard_key} not found or empty.")
                return []

            user_keys = [member for member, score in top_players_with_scores]
            
            # Use a pipeline for efficiency to fetch the 'email' field for all 10 users
            pipeline = self.redis.pipeline()
            for user_key in user_keys:
                pipeline.hget(user_key, 'email')
            
            emails = pipeline.execute()
            
            # Combine the results (user_id, score, email)
            results = []
            for i, (member, score) in enumerate(top_players_with_scores):
                # We need the email for the final result list
                email = emails[i]
                
                results.append({
                    'rank': i + 1,
                    'user_id': member,
                    'score': int(score),
                    'email': email
                })

            print("Top 10 players details:")
            for item in results:
                print(f"Rank {item['rank']} (ID: {item['user_id']}): {item['email']} (Score: {item['score']})")

            # Return only the list of email IDs as requested by the prompt
            return [item['email'] for item in results]

        except Exception as e:
            print(f"Error executing query 5: {e}")
            print_stack()
            return []

if __name__ == '__main__':
    rs = Redis_Client()
    rs.connect()

    if rs.redis:
        # --- Data Loading (Insert) ---
        print("\n--- Load Data (Insert/Update) ---")
        # clean existing data
        rs.redis.flushdb()
        user_count = rs.load_users("datasets/users.txt")
        score_results = rs.load_scores("datasets/userscores.csv")
        
        # --- Query Execution ---
        print("\n--- Query 1: User 299 Attributes ---")
        rs.query1(299)
        
        print("\n--- Query 2: User 2836 Coordinates ---")
        # Expected Output: longitude and latitude of user:2836
        rs.query2(2836)
        
        print("\n--- Query 3: Scan (IDs not starting with odd number) ---")
        # Expected Output: List of user:IDs starting with 0, 2, 4, 6, 8 (e.g., user:20, user:42) from the scan segment
        rs.query3()
        
        print("\n--- Query 4: Female in China/Russia with Latitude [40, 46] ---")
        # Expected Output: List
        rs.query4()
        
        print("\n--- Query 5: Top 10 Emails in Leaderboard:2 ---")
        # Expected Output: Top 10 user emails by score from the leaderboard:2 ZSET
        rs.query5()
