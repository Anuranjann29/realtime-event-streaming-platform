from faker import Faker
from datetime import datetime, timezone
import random
from .models import TransactionEvent, AppEvent

fake = Faker()

MERCHANTS = ["Amazon", "Uber", "Walmart", "Target", "Apple", "Netflix"]
STATUSES = ["APPROVED", "DECLINED", "PENDING"]
EVENT_TYPES = ["LOGIN", "LOGOUT", "VIEW_ITEM", "ADD_TO_CART", "CHECKOUT"]
DEVICES = ["ios", "android", "web"]

def generate_transaction():
    return TransactionEvent(
        user_id=str(fake.uuid4()),
        amount=round(random.uniform(2, 500), 2),
        status=random.choice(STATUSES),
        merchant=random.choice(MERCHANTS),
        event_time=datetime.now(timezone.utc),
    )

def generate_app_event():
    return AppEvent(
        user_id=str(fake.uuid4()),
        event_type=random.choice(EVENT_TYPES),
        device=random.choice(DEVICES),
        ip=fake.ipv4_public(),
        event_time=datetime.now(timezone.utc),
    )
