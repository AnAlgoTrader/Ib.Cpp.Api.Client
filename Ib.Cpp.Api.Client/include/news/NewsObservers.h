#pragma once

#include "NewsBulletin.pb.h"
#include "TickNews.pb.h"
#include "core/Request.h"

// Called on the reader thread; keep it short.
namespace news {
    // A live headline subscription.
    class HeadlineObserver {
    public:
        virtual ~HeadlineObserver() = default;

        virtual void onHeadline(const protobuf::TickNews &) {
        }

        // The subscription is over: TWS rejected it or the connection closed.
        virtual void onError(const core::RequestError &) {
        }
    };

    // System and exchange bulletins sent by IB.
    class BulletinObserver {
    public:
        virtual ~BulletinObserver() = default;

        virtual void onBulletin(const protobuf::NewsBulletin &) {
        }

        // The connection closed.
        virtual void onError(const core::RequestError &) {
        }
    };
}
