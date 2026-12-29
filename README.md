# Architecture

![image info](./architecture.png)
- A producer consumer model architecture decouples:
    1. the different frequencies in which different types of data are written
    2. the syncronization logic for detections (consumer),
    3. the api streaming logic is kept simple via the kafka x fastapi streams integration.
- The customer facing API logic is simple (just forward a kafka stream) and therefore less error prone.
- Complex transformations happen in background processes and integrated via a staging area as is best practice (kafka in this case)
- Producers are the object and motion tracking data which don't consume from Kafka just write to a topic (from a parquet file) at a fixed rate.
- Producers and Consumers implement an iterator pattern (implement __next__),
    1. Simple to read data ex: for motion in motion_producer:
    2. Hides all the complex kafka subscription i/o from the user
    3. Runs in a separate process (multiprocess library) to get around the global interpreter lock and simulate real parallelism

## Consumers
- The Consumer is an abstract class that reads from both object + motion endpoints and write to a third topic 'detections'.
- The specific algorithm the consumer reconciles the 2 streams depends on its implementation of the syncronize_data method which is abstract.
- Common logic for all consumers such as subscribing to topics, is factored away into the abstract base class making it easy to try new strategies with zero code duplication.
- Consumers are insantiated using a ConsumerFactory class which exhibits polymorphism, it returns an instance of the Consumer depending on the strategy (enum) it was given as an argument
- Two specific implementations were provided Temporal and Kalman filter based syncronization

## Temporal Synchronization
Exploits spacial and temporal proximity to match motion to objects.

Algorithm:

1. Searches for motion events that occurred within a time window (default 500ms).
2. If multiple motion events exist, selects the best match based on Intersection over Union (IoU).
3. If a match is found, assigns the object's velocity based on motion.
4. If no motion is found, velocity defaults to [0, 0].
5. Objects are assigned persistent IDs by checking if an object matches a previously tracked bounding box.
6. A confidence score is returned based on how confident the stream is that the object id is correct

## Kalman Filter Synchronization
Kalman filters are used to correct noisy signals. The noise in this scenerio arises from the drift in frequency between the motion and object data arriving at different times. The kalman filter 'correlates' both signals and predicts the current state of the screen using linear dynamics. However it's easy to extend to non linear correction using an extended kalman filter or particle filter if the dynamics indicate a high degree of acceleration/changing velocity.

Algorithm:

1) Assigns a persistent ID using spatial proximity.
2) If the object is new, initializes a Kalman Filter for tracking.
3) If the object already exists, updates its filter with the new measurement.
4) Uses the Kalman Filter to predict the object's next position.
5) Matches the predicted position to motion data using IoU.
6) If a motion match is found, assigns velocity; otherwise, keeps the last estimated velocity.

Advantages:
1) Handles occlusions better than temporal matching.
2) Smooths noisy detections by leveraging motion history.
3) Predicts movement, reducing reliance on perfect data.
4) Best For: More complex motion tracking where objects move predictably over time.


## Usage
### Docker
1. STRATEGY=[kalman,temporal] docker-compose up
2. ex: STRATEGY=kalman docker-compose up


## Notes
1) Used setup.py to build an isolated python package called detections.
2) No relative imports, ../../ all starting from the base package detections.
3) Parameterized application using env so switching producer/consumer freq, is simple as changing an env file
4) The detections stream combines both position and motion data into a single json with a unique id so the consumer
   can track how an objects position changes over time. The 'extra' key is for unique implementations to add there own
   unique attributes while keeping to a common schema. For example, the kalman filter adds a next 'predicted position' in that
   JSON response
```
{
  "timestamp": 1710381546645,
  "motion": {
    "timestamp": 1710381547010,
    "bounding_box": [
      [
        0.6474736181942703,
        0.21098186696203047
      ],
      [
        1.0330117427333834,
        0.6676987103345884
      ]
    ],
    "velocity": [
      4.267943940988035,
      1.4800670148031454
    ],
    "iou": 0.4147301875215054
  },
  "object": {
    "timestamp": 1710381546645,
    "object_type": "animal",
    "bounding_box": [
      [
        0.6647931811982049,
        0.07821262929671158
      ],
      [
        0.9073922001519332,
        0.5670622385589137
      ]
    ],
    "object_id": "other-4fccbff1-ee12-5da7-a045-ea69453eea32",
    "velocity": [
      4.267943940988035,
      1.4800670148031454
    ],
    "confidence": 0.4147301875215054,
    "extra": {
      "predicted_position": [
        0.7731875697899971,
        0.34092648395287056
      ]
    }
  }
}
```
5) curl -N http://localhost:8000/detections/{API_ENDPOINT}
6) The frequency difference was fixed by downsampling to the lower frequency rate, using motion to object matching via an IoU
   coordinate matching to identify how fast different objects are moving (temporal difference) as well as using kalman filters which excel at smoothing and correct errors between noisy measurements.


## Future Improvements w/ More Time
1) Integrate pydantic x kafka to ensure all kafka messages read and write adhere to a strict type schema
2) Add more consumers such as particle filters, bayesian methods, kinematics, linear interpolation to track objects with higher percision.
3) Write integration & regression test cases that express accuracy on known object movements
4) Exploit kafka consumer groups and partitions to increase parallelism
5) The line self.motion_df = pd.concat([self.motion_df, new_motion], ignore_index=True) can be improved.
    Repeated concats on new data arrival is a somewhat expensive operation, which might struggle at high throughputs and large data frames. By using numpy arrays that are pre initalized to a large buffer size, we can increase throughput and add to the numpy array in constant time by keeping track of the current index. A circular queue type data structure could also work (if old motion data is not matched, overwrite it after some time)