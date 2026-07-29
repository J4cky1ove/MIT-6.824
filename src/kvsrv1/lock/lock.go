package lock

import (
	"6.5840/kvtest1"
	"6.5840/kvsrv1/rpc"
	"crypto/rand"
    "math/big"
    "strconv"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk
	lockname string
	id string
	// You may add code here
}

func generateRandID() string {
    n, _ := rand.Int(rand.Reader, big.NewInt(1<<62))
    return strconv.FormatInt(n.Int64(), 10)
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{ck: ck, lockname: lockname, id: generateRandID()}
	// You may add code here
	return lk
}

func (lk *Lock) Acquire() {
	// Your code here
	for {
		lockStatus, lockVersion, lockErr := lk.ck.Get(lk.lockname)
		if lockErr == rpc.ErrNoKey{
			err := lk.ck.Put(lk.lockname, lk.id, 0)
			if err == rpc.OK {
				return
			}
		} else { // must be rpc.OK in this case
			if lockStatus == "unlocked" {
				err := lk.ck.Put(lk.lockname, lk.id, lockVersion)
				if err == rpc.OK {
					return
				}
			} else { 
				// case 1: lockStatus is locked because I just set it to 
				// locked but I actually dont know it
				// case 2: when I wanna acquire the lock, but someone is holding
				// the lock right now

				// To solve this we change the lock status to lock id so that I can
				// see is it me holding to lock last time but response just
				// get dropped
				if lockStatus == lk.id {
					// if it was me holding the lock, that means I actually
					// finish the job acquiring the lock
					return
				} 
				// if it was not me, that means someone else is holding the 
				// lock, and I need to retry until they release the lock
			}
		} 
	}
}

func (lk *Lock) Release() {
	// Your code here
	for {
		lockStatus, lockVersion, lockErr := lk.ck.Get(lk.lockname)
		if lockErr == rpc.OK {
			if lockStatus == lk.id {
				err := lk.ck.Put(lk.lockname, "unlocked", lockVersion)
				if err == rpc.OK {
					return
				}
			} else {
				return
			}
		}
	}
}
