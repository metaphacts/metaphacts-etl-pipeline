def main(event, context):
    status = event.get("status")
    id = event.get("id")
    if status == "SUCCEEDED":
        return {"status": "SUCCEEDED", "id": id}
    elif status == "Complete":
        return {"status": "SUCCEEDED", "id": id}
    else:
        return {"status": "FAILED", "id": id}