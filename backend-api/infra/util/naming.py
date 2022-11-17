import pulumi


def tag_name():
    target_environment = pulumi.get_stack()
    project = pulumi.get_project()

    return f"{target_environment}-{project}"


TAG = tag_name()
