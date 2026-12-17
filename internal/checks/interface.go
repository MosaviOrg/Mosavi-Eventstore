package checks

import (
	"github.com/MosaviOrg/Mosavi-Eventstore"
	"github.com/MosaviOrg/Mosavi-Eventstore/badger"
	"github.com/MosaviOrg/Mosavi-Eventstore/bluge"
	"github.com/MosaviOrg/Mosavi-Eventstore/edgedb"
	"github.com/MosaviOrg/Mosavi-Eventstore/lmdb"
	"github.com/MosaviOrg/Mosavi-Eventstore/mongo"
	"github.com/MosaviOrg/Mosavi-Eventstore/mysql"
	"github.com/MosaviOrg/Mosavi-Eventstore/postgresql"
	"github.com/MosaviOrg/Mosavi-Eventstore/sqlite3"
	"github.com/MosaviOrg/Mosavi-Eventstore/strfry"
)

// compile-time checks to ensure all backends implement Store
var (
	_ eventstore.Store = (*badger.BadgerBackend)(nil)
	_ eventstore.Store = (*lmdb.LMDBBackend)(nil)
	_ eventstore.Store = (*edgedb.EdgeDBBackend)(nil)
	_ eventstore.Store = (*postgresql.PostgresBackend)(nil)
	_ eventstore.Store = (*mongo.MongoDBBackend)(nil)
	_ eventstore.Store = (*sqlite3.SQLite3Backend)(nil)
	_ eventstore.Store = (*strfry.StrfryBackend)(nil)
	_ eventstore.Store = (*bluge.BlugeBackend)(nil)
	_ eventstore.Store = (*mysql.MySQLBackend)(nil)
)
