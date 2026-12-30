import inspect
import uuid

import datajoint as dj

top_level_namespace_id = uuid.UUID("00000000-0000-0000-0000-000000000000")


class Basic(dj.Manual):
    definition = """
    item : uuid
    ---
    number : int
    """


class BasicComputed(dj.Computed):
    definition = """
    # Computed table whose primary key is FK-derived from a uuid attribute
    -> Basic
    ---
    value : int32
    """

    def make(self, key):
        self.insert1(dict(key, value=1))


class Topic(dj.Manual):
    definition = """
    # A topic for items
    topic_id : uuid   # internal identification of a topic, reflects topic name
    ---
    topic : varchar(8000)   # full topic name used to generate the topic id
    """

    def add(self, topic):
        """add a new topic with a its UUID"""
        self.insert1(dict(topic_id=uuid.uuid5(top_level_namespace_id, topic), topic=topic))


class Word(dj.Lookup):
    definition = """
    # A word that names an item of each topic
    word : varchar(32)
    """
    contents = [("Habenula",), ("Hippocampus",), ("Hypothalamus",), ("Hypophysis",)]


class Item(dj.Computed):
    definition = """
    -> Topic
    -> Word
    ---
    item_id : uuid  # internal identification of the item, from its topic and word
    """

    def make(self, key):
        self.insert1(dict(key, item_id=uuid.uuid5(key["topic_id"], key["word"])))


LOCALS_UUID = {k: v for k, v in locals().items() if inspect.isclass(v)}
__all__ = list(LOCALS_UUID)
