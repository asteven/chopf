from fastapi import FastAPI

from lightkube.resources.core_v1 import Pod

import chopf


app = FastAPI()


@app.get("/")
async def root():
    return {"message": "Hello World"}

@app.get("/namespaces/")
async def get_namespaces():
    return chopf.manager.namespaces

@app.post("/namespaces/")
async def add_namespace(namespace: str):
    chopf.manager.namespaces.add(namespace)
    await chopf.manager.add_namespace(namespace)

@app.delete("/namespaces/{namespace}")
async def remove_namespace(namespace: str):
    chopf.manager.namespaces.discard(namespace)
    await chopf.manager.remove_namespace(namespace)

@app.get("/resources/")
async def get_resources():
    resources_names = [
        '%s/%s' % (resource.apiVersion, resource.kind)
        for resource in chopf.manager._active_resources
    ]
    return resources_names

@app.post("/resources/")
async def add_resource(resource_name: str):
    version,kind = resource_name.split('/')
    await chopf.manager.add_resource(version=version, kind=kind)

@app.delete("/resources/")
async def remove_resource(resource_name: str):
    version,kind = resource_name.split('/')
    await chopf.manager.remove_resource(version=version, kind=kind)

