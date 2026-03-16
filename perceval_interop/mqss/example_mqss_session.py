from perceval import BasicState, Matrix, ProviderFactory, RemoteJob, Unitary
from perceval.algorithm import Sampler
import perceval_interop


MQSS_BASE_URL = "https://your-mqss-endpoint"
MQSS_TOKEN = "your-token"
MQSS_RESOURCE = "your-mqss-resource"

session = ProviderFactory.get_provider(
    "MQSS",
    platform_name=MQSS_RESOURCE,
    token=MQSS_TOKEN,
    base_url=MQSS_BASE_URL,
)

processor = session.build_remote_processor()

processor.add(0, Unitary(Matrix.random_unitary(4)))
processor.with_input(BasicState([1, 0, 1, 0]))

sampler = Sampler(processor, max_shots_per_call=1000)

job = sampler.sample_count.execute_async(1000)
print("job id:", job.id)

print("status:", job.status)

results = job.get_results()
print("results:", results)
