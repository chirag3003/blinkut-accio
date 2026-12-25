# Blinkut

The flash sale domain: customers compete for limited stock at dark stores, and
each unit is promised to at most one of them.

## Language

**Customer**:
A person who browses, reserves and pays. An authenticated **Customer** owns their **Reservations** and orders.
_Avoid_: Buyer, user, shopper

**Reservation**:
A time-limited claim by one **Customer** on a quantity of one product at one store, taking those units out of availability until it is confirmed, released or expires.
_Avoid_: Hold, cart item, lock

**Reservation Release**:
The cancellation of a **Reservation** before it is confirmed, returning its units to availability. Expiry is a separate outcome.
_Avoid_: Release (unqualified), unlock

**Stock Release**:
The moment new sale units become available to reserve, such as the 8 PM drop.
_Avoid_: Release (unqualified), drop, launch
