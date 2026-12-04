def add(left, right):
    return left + right


def average(values):
    if not values:
        raise ValueError("Cannot average an empty sequence")
    return sum(values) / len(values)
