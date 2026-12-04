/* Rax -- A radix tree implementation.
 *
 * Copyright (c) 2017-2018, Redis Ltd.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 *   * Redistributions of source code must retain the above copyright notice,
 *     this list of conditions and the following disclaimer.
 *   * Redistributions in binary form must reproduce the above copyright
 *     notice, this list of conditions and the following disclaimer in the
 *     documentation and/or other materials provided with the distribution.
 *   * Neither the name of Redis nor the names of its contributors may be used
 *     to endorse or promote products derived from this software without
 *     specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */

#ifndef RAX_H
#define RAX_H

#include <stddef.h>
#include <stdint.h>

/* BEGIN SEARCH */
/* Rename symbols to avoid collision with core Valkey's Rax implementation. */
#define rax vs_rax
#define raxNode vs_raxNode
#define raxStack vs_raxStack
#define raxIterator vs_raxIterator
#define raxNodeCallback vs_raxNodeCallback
#define raxMutateCallback vs_raxMutateCallback

/* Public API */
#define raxNew vs_raxNew
#define raxInsert vs_raxInsert
#define raxTryInsert vs_raxTryInsert
#define raxRemove vs_raxRemove
#define raxFind vs_raxFind
#define raxMutate vs_raxMutate
#define raxFree vs_raxFree
#define raxFreeWithCallback vs_raxFreeWithCallback
#define raxStart vs_raxStart
#define raxSeek vs_raxSeek
#define raxSeekSubTree vs_raxSeekSubTree
#define raxNext vs_raxNext
#define raxPrev vs_raxPrev
#define raxRandomWalk vs_raxRandomWalk
#define raxCompare vs_raxCompare
#define raxStop vs_raxStop
#define raxEOF vs_raxEOF
#define raxShow vs_raxShow
#define raxSize vs_raxSize
#define raxAllocSize vs_raxAllocSize
#define raxTouch vs_raxTouch
#define raxSetDebugMsg vs_raxSetDebugMsg
#define raxSetData vs_raxSetData
#define raxGetSubtreeItemCount vs_raxGetSubtreeItemCount

/* Internal API */
#define raxAddChild vs_raxAddChild
#define raxCompressNode vs_raxCompressNode
#define raxDebugMsg vs_raxDebugMsg
#define raxDebugShowNode vs_raxDebugShowNode
#define raxFindParentLink vs_raxFindParentLink
#define raxGenericInsert vs_raxGenericInsert
#define raxGetData vs_raxGetData
#define raxIteratorAddChars vs_raxIteratorAddChars
#define raxIteratorDelChars vs_raxIteratorDelChars
#define raxIteratorNextStep vs_raxIteratorNextStep
#define raxIteratorPrevStep vs_raxIteratorPrevStep
#define raxLowWalk vs_raxLowWalk
#define raxNewNode vs_raxNewNode
#define raxReallocForData vs_raxReallocForData
#define raxRecursiveFree vs_raxRecursiveFree
#define raxRecursiveShow vs_raxRecursiveShow
#define raxRemoveChild vs_raxRemoveChild
#define raxSeekGreatest vs_raxSeekGreatest
#define raxStackInit vs_raxStackInit
#define raxStackPush vs_raxStackPush
#define raxStackPop vs_raxStackPop
#define raxStackPeek vs_raxStackPeek
#define raxStackFree vs_raxStackFree
/* END SEARCH */

#ifdef __cplusplus
extern "C" {
#endif

/* Representation of a radix tree as implemented in this file, that contains
 * the strings "foo", "foobar" and "footer" after the insertion of each
 * word. When the node represents a key inside the radix tree, we write it
 * between [], otherwise it is written between ().
 *
 * This is the vanilla representation:
 *
 *              (f) ""
 *                \
 *                (o) "f"
 *                  \
 *                  (o) "fo"
 *                    \
 *                  [t   b] "foo"
 *                  /     \
 *         "foot" (e)     (a) "foob"
 *                /         \
 *      "foote" (r)         (r) "fooba"
 *              /             \
 *    "footer" []             [] "foobar"
 *
 * However, this implementation implements a very common optimization where
 * successive nodes having a single child are "compressed" into the node
 * itself as a string of characters, each representing a next-level child,
 * and only the link to the node representing the last character node is
 * provided inside the representation. So the above representation is turned
 * into:
 *
 *                  ["foo"] ""
 *                     |
 *                  [t   b] "foo"
 *                  /     \
 *        "foot" ("er")    ("ar") "foob"
 *                 /          \
 *       "footer" []          [] "foobar"
 *
 * However this optimization makes the implementation a bit more complex.
 * For instance if a key "first" is added in the above radix tree, a
 * "node splitting" operation is needed, since the "foo" prefix is no longer
 * composed of nodes having a single child one after the other. This is the
 * above tree and the resulting node splitting after this event happens:
 *
 *
 *                    (f) ""
 *                    /
 *                 (i o) "f"
 *                 /   \
 *    "firs"  ("rst")  (o) "fo"
 *              /        \
 *    "first" []       [t   b] "foo"
 *                     /     \
 *           "foot" ("er")    ("ar") "foob"
 *                    /          \
 *          "footer" []          [] "foobar"
 *
 * Similarly after deletion, if a new chain of nodes having a single child
 * is created (the chain must also not include nodes that represent keys),
 * it must be compressed back into a single node.
 *
 */

#define RAX_NODE_MAX_SIZE ((1 << 29) - 1)
typedef struct raxNode {
    uint32_t iskey : 1;   /* Does this node contain a key? */
    uint32_t isnull : 1;  /* Associated value is NULL (don't store it). */
    uint32_t iscompr : 1; /* Node is compressed. */
    uint32_t size : 29;   /* Number of children, or compressed string len. */
    uint64_t subtree_items; // SEARCH
    /* Data layout is as follows:
     *
     * If node is not compressed we have 'size' bytes, one for each children
     * character, and 'size' raxNode pointers, point to each child node.
     * Note how the character is not stored in the children but in the
     * edge of the parents:
     *
     * [header iscompr=0][abc][a-ptr][b-ptr][c-ptr](value-ptr?)
     *
     * if node is compressed (iscompr bit is 1) the node has 1 children.
     * In that case the 'size' bytes of the string stored immediately at
     * the start of the data section, represent a sequence of successive
     * nodes linked one after the other, for which only the last one in
     * the sequence is actually represented as a node, and pointed to by
     * the current compressed node.
     *
     * [header iscompr=1][xyz][z-ptr](value-ptr?)
     *
     * Both compressed and not compressed nodes can represent a key
     * with associated data in the radix tree at any level (not just terminal
     * nodes).
     *
     * If the node has an associated key (iskey=1) and is not NULL
     * (isnull=0), then after the raxNode pointers pointing to the
     * children, an additional value pointer is present (as you can see
     * in the representation above as "value-ptr" field).
     */
    unsigned char data[];
} raxNode;

/* raxPadding() measures from offsetof(raxNode, data) while node allocation
 * uses sizeof(raxNode), so the two must agree. */
#ifdef __cplusplus
static_assert(offsetof(raxNode, data) % sizeof(void *) == 0,
              "raxNode header must be pointer-aligned");
static_assert(offsetof(raxNode, data) == sizeof(raxNode),
              "raxNode must have no trailing padding before data");
#else
_Static_assert(offsetof(raxNode, data) % sizeof(void *) == 0,
               "raxNode header must be pointer-aligned");
_Static_assert(offsetof(raxNode, data) == sizeof(raxNode),
               "raxNode must have no trailing padding before data");
#endif

/* Return the padding needed in the characters section of a node having size
 * 'nodesize'. The padding is needed to store the child pointers to aligned
 * addresses. */
#define raxPadding(nodesize)                                     \
  ((sizeof(void *) -                                             \
    (((nodesize) + offsetof(raxNode, data)) % sizeof(void *))) & \
   (sizeof(void *) - 1))

typedef struct rax {
    raxNode *head;     /* Pointer to root node of tree */
    uint64_t numele;   /* Number of keys in the tree */
    uint64_t numnodes; /* Number of rax nodes in the tree */
    size_t alloc_size; /* Total allocation size of the tree in bytes */
} rax;

/* Stack data structure used by raxLowWalk() in order to, optionally, return
 * a list of parent nodes to the caller. The nodes do not have a "parent"
 * field for space concerns, so we use the auxiliary stack when needed. */
#define RAX_STACK_STATIC_ITEMS 32
typedef struct raxStack {
    void **stack;           /* Points to static_items or an heap allocated array. */
    size_t items, maxitems; /* Number of items contained and total space. */
    /* Up to RAXSTACK_STACK_ITEMS items we avoid to allocate on the heap
     * and use this static array of pointers instead. */
    void *static_items[RAX_STACK_STATIC_ITEMS];
    int oom; /* True if pushing into this stack failed for OOM at some point. */
} raxStack;

/* Optional callback used for iterators and be notified on each rax node,
 * including nodes not representing keys. If the callback returns true
 * the callback changed the node pointer in the iterator structure, and the
 * iterator implementation will have to replace the pointer in the radix tree
 * internals. This allows the callback to reallocate the node to perform
 * very special operations, normally not needed by normal applications.
 *
 * This callback is used to perform very low level analysis of the radix tree
 * structure, scanning each possible node (but the root node), or in order to
 * reallocate the nodes to reduce the allocation fragmentation (this is the
 * server's application for this callback).
 *
 * This is currently only supported in forward iterations (raxNext) */
typedef int (*raxNodeCallback)(raxNode **noderef);

/* Radix tree iterator state is encapsulated into this data structure. */
#define RAX_ITER_STATIC_LEN 128
#define RAX_ITER_JUST_SEEKED (1 << 0) /* Iterator was just seeked. Return current \
                                         element for the first iteration and      \
                                         clear the flag. */
#define RAX_ITER_EOF (1 << 1)         /* End of iteration reached. */
#define RAX_ITER_SAFE (1 << 2)        /* Safe iterator, allows operations while \
                                         iterating. But it is slower. */
#define RAX_ITER_SUB_TREE (1 << 3)    /* SEARCH - restrict iteration to sub-tree. */

typedef struct raxIterator {
    int flags;
    rax *rt;            /* Radix tree we are iterating. */
    unsigned char *key; /* The current string. */
    void *data;         /* Data associated to this key. */
    size_t key_len;     /* Current key length. */
    size_t key_max;     /* Max key len the current key buffer can hold. */
    unsigned char key_static_string[RAX_ITER_STATIC_LEN];
    raxNode *node;           /* Current node. Only for unsafe iteration. */
    raxStack stack;          /* Stack used for unsafe iteration. */
    raxNodeCallback node_cb; /* Optional node callback. Normally set to NULL. */
    raxNode *head;           /* SEARCH - Used to limit iteration to a subtree */
} raxIterator;

/* BEGIN SEARCH */
/* Used to modify the subtree_items count */
typedef enum {
    NONE,
    ADD,
    SUBTRACT
} item_count_op;

/* Callback type for raxMutate. Receives current value (NULL if key doesn't
 * exist) and the passed through caller context. Returns new value (NULL to
 * delete the key). */
typedef void *(*raxMutateCallback)(void *current_value, void *caller_context);

uint32_t raxGetSubtreeItemCount(rax *rax, unsigned char *s, size_t len);
int raxSeekSubTree(raxIterator *it, unsigned char *ele, size_t len);
int raxMutate(rax *rax, unsigned char *s, size_t len, raxMutateCallback callback, void *caller_context, item_count_op op);
/* END SEARCH */

/* Exported API. */
rax *raxNew(void);
int raxInsert(rax *rax, unsigned char *s, size_t len, void *data, void **old);
int raxTryInsert(rax *rax, unsigned char *s, size_t len, void *data, void **old);
int raxRemove(rax *rax, unsigned char *s, size_t len, void **old);
int raxFind(rax *rax, unsigned char *s, size_t len, void **value);
void raxFree(rax *rax);
void raxFreeWithCallback(rax *rax, void (*free_callback)(void *));
void raxStart(raxIterator *it, rax *rt);
int raxSeek(raxIterator *it, const char *op, unsigned char *ele, size_t len);
int raxNext(raxIterator *it);
int raxPrev(raxIterator *it);
int raxRandomWalk(raxIterator *it, size_t steps);
int raxCompare(raxIterator *iter, const char *op, unsigned char *key, size_t key_len);
void raxStop(raxIterator *it);
int raxEOF(raxIterator *it);
void raxShow(rax *rax);
uint64_t raxSize(rax *rax);
size_t raxAllocSize(rax *rax);
unsigned long raxTouch(raxNode *n);
void raxSetDebugMsg(int onoff);

/* Internal API. May be used by the node callback in order to access rax nodes
 * in a low level way, so this function is exported as well. */
void raxSetData(raxNode *n, void *data);

#ifdef __cplusplus
}
#endif

#endif
