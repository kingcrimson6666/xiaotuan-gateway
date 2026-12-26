package access

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

//go:embed mysql.sql
var schema string

type MySQL struct {
	db               *sql.DB
	periodic, owners rechecks
}

func Connect(ctx context.Context, dsn string) (*MySQL, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.DBName == "" || cfg.MultiStatements || cfg.AllowAllFiles || cfg.TLSConfig == "skip-verify" || cfg.TLSConfig == "preferred" {
		return nil, ErrStore
	}
	if cfg.Net != "unix" && !strings.HasPrefix(cfg.Addr, "127.0.0.1:") && !strings.HasPrefix(cfg.Addr, "[::1]:") && cfg.TLSConfig != "true" {
		return nil, ErrStore
	}
	cfg.Timeout = 3 * time.Second
	cfg.ReadTimeout = 4 * time.Second
	cfg.WriteTimeout = 4 * time.Second
	c, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, ErrStore
	}
	db := sql.OpenDB(c)
	db.SetMaxOpenConns(12)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(3 * time.Minute)
	if db.PingContext(ctx) != nil {
		db.Close()
		return nil, ErrStore
	}
	return &MySQL{db: db}, nil
}
func (s *MySQL) Close() error                          { return s.db.Close() }
func (s *MySQL) PingContext(ctx context.Context) error { return s.db.PingContext(ctx) }
func (s *MySQL) Init(ctx context.Context) error {
	for _, q := range strings.Split(schema, ";") {
		if strings.TrimSpace(q) != "" {
			if _, err := s.db.ExecContext(ctx, q); err != nil {
				return err
			}
		}
	}
	return nil
}

// Enroll never re-enables a previously revoked device.
func (s *MySQL) Enroll(ctx context.Context, a, d string) error {
	if !Name(a) || !Name(d) {
		return ErrDenied
	}
	return s.transact(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "INSERT INTO ag_users(account) VALUES(?) ON DUPLICATE KEY UPDATE account=account", a); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "INSERT INTO ag_devices(account,device) VALUES(?,?) ON DUPLICATE KEY UPDATE device=device", a, d)
		return err
	})
}
func (s *MySQL) Issue(ctx context.Context, a, x string, ttl time.Duration) (string, error) {
	if !Name(a) || !Instance(x) || ttl <= 0 || ttl > 10*time.Minute {
		return "", ErrDenied
	}
	code := Secret()
	_, err := s.db.ExecContext(ctx, "INSERT INTO ag_codes(digest,account,instance,expires) VALUES(?,?,?,?)", Digest(code), a, x, time.Now().Add(ttl).Unix())
	if err != nil {
		return "", ErrStore
	}
	return code, nil
}
func (s *MySQL) transact(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ErrStore
	}
	defer tx.Rollback()
	if err = fn(tx); err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && (me.Number == 1062 || me.Number == 1213) {
			return ErrConflict
		}
		if errors.Is(err, ErrConflict) || errors.Is(err, ErrDenied) {
			return err
		}
		return ErrStore
	}
	if tx.Commit() != nil {
		return ErrStore
	}
	return nil
}

type queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// Serialise mutations on a device while keeping its account enabled for the
// transaction. Only the device registry is writable by the gateway. Requesting
// an exclusive lock on both tables requires an unnecessary user-table grant.
const deviceLock = " FOR UPDATE OF d FOR SHARE OF u"

func check(ctx context.Context, q queryer, p Person, lock string) error {
	if !p.Expires.After(time.Now()) {
		return ErrDenied
	}
	var one int
	err := q.QueryRowContext(ctx, "SELECT 1 FROM ag_devices d JOIN ag_users u ON u.account=d.account WHERE d.account=? AND device=? AND epoch=? AND d.enabled=1 AND u.enabled=1"+lock, p.Account, p.Device, p.Epoch).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrDenied
	}
	if err != nil {
		return ErrStore
	}
	return nil
}
func (s *MySQL) Check(ctx context.Context, p Person) error { return check(ctx, s.db, p, "") }
func (s *MySQL) lookup(ctx context.Context, field, key string) (Binding, error) {
	var b Binding
	err := s.db.QueryRowContext(ctx, "SELECT b.account,b.instance,b.generation FROM ag_bindings b JOIN ag_users u ON b.account=u.account WHERE u.enabled=1 AND b."+field+"=?", key).Scan(&b.Account, &b.Instance, &b.Generation)
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrDenied
	}
	if err != nil {
		return b, ErrStore
	}
	return b, nil
}
func (s *MySQL) Owner(ctx context.Context, x string) (Binding, error) {
	return s.lookup(ctx, "instance", x)
}
func (s *MySQL) Bound(ctx context.Context, a string) (Binding, error) {
	return s.lookup(ctx, "account", a)
}
func audit(ctx context.Context, tx *sql.Tx, p Person, op, target string) error {
	_, err := tx.ExecContext(ctx, "INSERT INTO ag_audit(account,device,action_name,target) VALUES(?,?,?,?)", p.Account, p.Device, op, target)
	return err
}

// A rejected binding transaction is rolled back, so record its outcome in
// a separate transaction. Never record a submitted code, digest or proposed
// foreign instance. Only a currently authenticated device can create a row.
func (s *MySQL) bindingResult(ctx context.Context, p Person, action string, err error) error {
	if !errors.Is(err, ErrConflict) {
		return err
	}
	if logErr := s.transact(ctx, func(tx *sql.Tx) error {
		if e := check(ctx, tx, p, ""); e != nil {
			return e
		}
		return audit(ctx, tx, p, action, "")
	}); logErr != nil {
		return logErr
	}
	return err
}
func (s *MySQL) Pair(ctx context.Context, p Person, code string) (Binding, error) {
	var b Binding
	if len(code) != 43 {
		return b, s.bindingResult(ctx, p, "pair_conflict", ErrConflict)
	}
	err := s.transact(ctx, func(tx *sql.Tx) error {
		if err := check(ctx, tx, p, deviceLock); err != nil {
			return err
		}
		var x string
		err := tx.QueryRowContext(ctx, "SELECT instance FROM ag_codes WHERE digest=? AND account=? AND used_at IS NULL AND expires>UNIX_TIMESTAMP() FOR UPDATE", Digest(code), p.Account).Scan(&x)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrConflict
		}
		if err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, "INSERT INTO ag_bindings(account,instance) VALUES(?,?)", p.Account, x)
		if err != nil {
			return err
		}
		id, err := res.LastInsertId()
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE ag_codes SET used_at=UNIX_TIMESTAMP() WHERE digest=?", Digest(code))
		if err != nil {
			return err
		}
		b = Binding{p.Account, x, uint64(id)}
		return audit(ctx, tx, p, "bind", x)
	})
	if err != nil {
		return Binding{}, s.bindingResult(ctx, p, "pair_conflict", err)
	}
	return b, nil
}
func (s *MySQL) Unbind(ctx context.Context, p Person, generation uint64) error {
	err := s.transact(ctx, func(tx *sql.Tx) error {
		if err := check(ctx, tx, p, deviceLock); err != nil {
			return err
		}
		r, err := tx.ExecContext(ctx, "DELETE FROM ag_bindings WHERE account=? AND generation=?", p.Account, generation)
		if err != nil {
			return err
		}
		if n, _ := r.RowsAffected(); n != 1 {
			return ErrConflict
		}
		return audit(ctx, tx, p, "unbind", fmt.Sprint(generation))
	})
	return s.bindingResult(ctx, p, "unbind_conflict", err)
}
func (s *MySQL) Revoke(ctx context.Context, p Person, d string) error {
	return s.transact(ctx, func(tx *sql.Tx) error {
		if err := check(ctx, tx, p, deviceLock); err != nil {
			return err
		}
		r, err := tx.ExecContext(ctx, "UPDATE ag_devices SET enabled=0,epoch=epoch+1 WHERE account=? AND device=? AND enabled=1", p.Account, d)
		if err != nil {
			return err
		}
		if n, _ := r.RowsAffected(); n != 1 {
			return ErrConflict
		}
		return audit(ctx, tx, p, "revoke", d)
	})
}

func (s *MySQL) Stats() sql.DBStats { return s.db.Stats() }

// RouteFor checks the device and reads its target in one committed snapshot.
// A valid device without a computer has a distinct result (ok=false, nil).
// No admission decision is stored or reused at delivery time.
func (s *MySQL) RouteFor(ctx context.Context, p Person) (b Binding, ok bool, err error) {
	if !p.Expires.After(time.Now()) {
		return Binding{}, false, ErrDenied
	}
	var x sql.NullString
	var generation uint64
	e := s.db.QueryRowContext(ctx, `SELECT d.account,b.instance,COALESCE(b.generation,0)
 FROM ag_devices d JOIN ag_users u ON u.account=d.account
 LEFT JOIN ag_bindings b ON b.account=d.account
 WHERE d.account=? AND d.device=? AND d.epoch=? AND d.enabled=1 AND u.enabled=1`, p.Account, p.Device, p.Epoch).Scan(&b.Account, &x, &generation)
	if errors.Is(e, sql.ErrNoRows) || !p.Expires.After(time.Now()) {
		return Binding{}, false, ErrDenied
	}
	if e != nil || ctx.Err() != nil || b.Account != p.Account {
		return Binding{}, false, ErrStore
	}
	if !x.Valid {
		return Binding{}, false, nil
	}
	if !Instance(x.String) || generation == 0 {
		return Binding{}, false, ErrStore
	}
	b.Instance, b.Generation = x.String, generation
	return b, true, nil
}
