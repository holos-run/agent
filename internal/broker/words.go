// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// What the broker says to the console in words. Each message of a report or
// an answer is one of these sentences, and the outbound allowlist denies
// any other: see PlacementRule and AnswerRule. None holds a value, so none
// can carry text of the cluster, such as what an admission policy or KRO
// says of an object. That text goes to the broker's log on the cluster.
// Values the console needs, such as a time or a counter, have fields of
// their own in the messages.
const (
	// The state of a claimed project's root.
	wordsRootUnseen    = "the broker created the project's root and does not see it yet"
	wordsRootUntouched = "KRO has not reconciled the project's root yet; if it stays so, the platform team checks that the project-root definition is installed"
	wordsRootStale     = "KRO has not reconciled the latest change of the project's root yet"
	wordsRootMaking    = "KRO is making what the project's root holds"
	wordsRootFailing   = "KRO could not make what the project's root holds yet; the broker's log and the status of the ProjectRoot, both on the cluster, have KRO's words"

	// A claim the policy refuses.
	wordsPolicyMissing    = "the cluster has no claim policy, so nobody may claim a project on it; the platform team commits one"
	wordsPolicyAddress    = "the cluster's claim policy does not list the person's email address, and allows no email domain"
	wordsPolicyDomain     = "the cluster's claim policy allows neither the person's email domain nor their email address"
	wordsPolicyCapPerson  = "the person holds as many projects on the cluster as its claim policy allows one person"
	wordsPolicyCapCluster = "the cluster holds as many projects as its claim policy allows"

	// A claim the cluster refuses.
	wordsRootReserved = "the cluster keeps the project's name, or a root of the name belongs to another person"
	wordsRootRefused  = "the cluster refused the project's root; the broker's log on the cluster says why"

	// A namespace the broker does not adopt.
	wordsAdoptDeleting = "a namespace of the project's name exists on the cluster and is being deleted; confirm the hand over again once it is gone"
	wordsAdoptArgoCD   = "a namespace of the project's name exists on the cluster, and the broker may not adopt it: Argo CD tracks it"
	wordsAdoptKRO      = "a namespace of the project's name exists on the cluster, and the broker may not adopt it: another KRO instance owns it"
	wordsAdoptRefused  = "a namespace of the project's name exists on the cluster, and the cluster does not let the broker adopt it; the broker's log on the cluster says why"
	wordsAdoptNoProof  = "a namespace of the project's name exists on the cluster, and the broker adopts it only with proof that you control it: make the ConfigMap holos-project-adoption in it, whose key placement holds the resource name of this placement, then confirm the hand over again"
	wordsAdoptOther    = "a namespace of the project's name exists on the cluster, and its ConfigMap holos-project-adoption does not name this placement: delete the ConfigMap, make it again with the resource name of this placement in its key placement, then confirm the hand over again"

	// A release.
	wordsReleased = "everyone's access to the project's namespace is cut, and its workloads keep running; the broker deletes the namespace at the purge time, unless the project is claimed again first"
	wordsDeleted  = "the project is released, and the broker holds no namespace of it on the cluster"
)

// The words of an answer.
const (
	wordsDropped        = "the broker dropped the record, which does not verify"
	wordsOtherKey       = "the record is not for the project or the object of its key"
	wordsOtherPlacement = "the record is for a placement on another cluster"
	wordsFirstWrite     = "the claim's first write does not verify, or is not the claim's"
	wordsInstance       = "the record's instance is not the object the record names"
	wordsStale          = "the broker holds a newer change than the record's"
	wordsOwnersHeld     = "the project's root holds the owner change"
	wordsOwnersRefused  = "the cluster refused the owner change; the broker's log on the cluster says why"
	wordsChoicesHeld    = "the project's namespace holds what its owners enabled"
	wordsGitNamespace   = "the project is claimed in Git, and the namespace of its name on the cluster is not the project's"
	wordsNotGitOwner    = "Git does not name the person as an owner of the project"
	wordsOtherKind      = "the broker makes no object of the kind the record names"
	wordsNoClaim        = "the broker holds no live claim of the project on the cluster"
	wordsObjectWritten  = "the object is written"
	wordsObjectRefused  = "the cluster refused the object; the broker's log on the cluster says why"

	// A change of a form.
	wordsFormSaved      = "the change is saved"
	wordsNotAMember     = "the cluster does not have the person as an owner or an editor of the project"
	wordsFormNotOffered = "the cluster has no such form, or the form does not allow the change"
	wordsNotUsable      = "the project may not use the capability now"
	wordsObjectNotFound = "the object is not on the cluster"
	wordsObjectExists   = "an object of the name exists on the cluster"
	wordsListFull       = "the list is full"
	wordsFormValue      = "the cluster does not take a value of the change; the broker's log on the cluster says why"
	wordsFormRefused    = "the cluster refused the change; the broker's log on the cluster says why"

	// A deletion of an object.
	wordsObjectDeleted    = "the object is gone, or the cluster is deleting it"
	wordsDeleteNotOffered = "the broker deletes no object of the kind for the capability"
	wordsObjectInGit      = "Argo CD makes the object from a Git repository, so it is deleted there"
	wordsObjectOwned      = "another object made this one, and it goes when that one is deleted"
)

// placementWords and answerWords are every message a PlacementReport and an
// Answer may hold, beside none.
var (
	placementWords = []string{
		wordsRootUnseen, wordsRootUntouched, wordsRootStale, wordsRootMaking, wordsRootFailing,
		wordsPolicyMissing, wordsPolicyAddress, wordsPolicyDomain, wordsPolicyCapPerson, wordsPolicyCapCluster,
		wordsRootReserved, wordsRootRefused,
		wordsAdoptDeleting, wordsAdoptArgoCD, wordsAdoptKRO, wordsAdoptRefused, wordsAdoptNoProof, wordsAdoptOther,
		wordsReleased, wordsDeleted,
	}
	answerWords = []string{
		wordsDropped, wordsOtherKey, wordsOtherPlacement, wordsFirstWrite, wordsInstance, wordsStale,
		wordsOwnersHeld, wordsOwnersRefused,
		wordsChoicesHeld, wordsGitNamespace, wordsNotGitOwner,
		wordsOtherKind, wordsNoClaim, wordsObjectWritten, wordsObjectRefused,
		wordsFormSaved, wordsNotAMember, wordsFormNotOffered, wordsNotUsable, wordsObjectNotFound, wordsObjectExists,
		wordsListFull, wordsFormValue, wordsFormRefused,
		wordsObjectDeleted, wordsDeleteNotOffered, wordsObjectInGit, wordsObjectOwned,
	}
)

// rootRefusedWords are the words of a claim whose root the cluster refused,
// by the reason the broker holds. The words come from the reason, and not
// from what the broker keeps beside it, which quotes the cluster.
func rootRefusedWords(r consolev1.Placement_Reason) string {
	if r == consolev1.Placement_REASON_NAME_RESERVED {
		return wordsRootReserved
	}
	return wordsRootRefused
}
