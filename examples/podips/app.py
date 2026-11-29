from fastapi import FastAPI

from lightkube.resources.core_v1 import Pod

import chopf


app = FastAPI()


# Create a pod informer that will keep watching pods for us.
pod_informer = chopf.informer(Pod)

# Register a custom indexer on the informers store.
@pod_informer.index('by_ip')
def index_by_ip(obj):
    ips = []
    try:
        pod_ips = obj.status.podIPs
        if pod_ips:
            ips = [item.ip for item in pod_ips]
    except AttributeError as e:
        print(e)
        pass
    finally:
        return ips


@app.get("/")
async def root():
    return {"message": "Hello World"}

@app.get("/pods/")
async def pods(namespace: str = None):
    print(f'items: {pod_informer.store._items}')
    print(f'indexers: {pod_informer.store._indexers}')
    print(f'indices: {pod_informer.store._indices}')
    if namespace:
        index = pod_informer.get_index('namespace')
        pod_list = index[namespace]
    else:
        pod_list = pod_informer.store.values()
        #pod_list = list(pod_informer.store)
    print(f'pod_list: {pod_list}')
    #return index
    pods = []
    for pod in pod_list:
        pods.append(f'{pod.metadata.namespace}/{pod.metadata.name}')
    return pods

@app.get("/pods-by-ip/")
async def pods_by_ip():
    index = pod_informer.get_index('by_ip')
    return index

@app.get("/pods-by-ip/{pod_ip}")
async def pods_by_ip(pod_ip=None):
    index = pod_informer.get_index('by_ip')
    if pod_ip is not None:
        return index[pod_ip]

